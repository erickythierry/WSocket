import NodeCache from '@cacheable/node-cache'
import { Boom } from '@hapi/boom'
import { randomBytes } from 'crypto'
import type Long from 'long'
import { proto } from '../../WAProto'
import { DEFAULT_CACHE_TTLS, KEY_BUNDLE_TYPE, MIN_PREKEY_COUNT, SERVER_ERROR_CODES } from '../Defaults'
import {
	CacheStore,
	MessageReceiptType,
	MessageRelayOptions,
	MessageUserReceipt,
	SocketConfig,
	WACallEvent,
	WAMessageKey,
	WAMessageStatus,
	WAMessageStubType,
	WAPatchName,
	WAPresence,
	PresenceData
} from '../Types'
import {
	aesDecryptCTR,
	aesEncryptGCM,
	cleanMessage,
	Curve,
	decodeMediaRetryNode,
	decodeMessageNode,
	decryptMessageNode,
	delay,
	derivePairingCodeKey,
	encodeBigEndian,
	encodeSignedDeviceIdentity,
	extractE2ESessionFromRetryReceipt,
	getCallStatusFromNode,
	getHistoryMsg,
	getNextPreKeys,
	getStatusFromReceiptType,
	hkdf,
	MISSING_KEYS_ERROR_TEXT,
	NACK_REASONS,
	retryReasonFor,
	NO_MESSAGE_FOUND_ERROR_TEXT,
	buildAckStanza,
	unixTimestampSeconds,
	xmppPreKey,
	xmppSignedPreKey
} from '../Utils'
import { makeMutex } from '../Utils/make-mutex'
import { storeTcTokensFromIqResult } from '../Utils/tc-token-utils'
import {
	areJidsSameUser,
	BinaryNode,
	getAllBinaryNodeChildren,
	getBinaryNodeChild,
	getBinaryNodeChildBuffer,
	getBinaryNodeChildren,
	getBinaryNodeChildString,
	isJidGroup,
	isJidMetaIa,
	isJidStatusBroadcast,
	isJidUser,
	isLidUser,
	jidDecode,
	jidEncode,
	jidNormalizedUser,
	S_WHATSAPP_NET
} from '../WABinary'
import { extractGroupMetadata } from './groups'
import { BoundedTtlMap } from '../Utils/bounded-ttl-map'
import { decryptBotChunk, parseBotChunkNode } from '../Utils/meta-ai'
import { makeGroupRefreshThrottle } from '../Utils/group-privacy'
import { makeStaleAddressingGuard, podeReenviarAposStaleAddressing } from '../Utils/stale-addressing'
import caches from '../Utils/cache-utils'
import { makeMessagesSocket } from './messages-send'

export const makeMessagesRecvSocket = (config: SocketConfig) => {
	const { logger, retryRequestDelayMs, maxMsgRetryCount, getMessage, shouldIgnoreJid, skipReceiptEvents } = config
	const pocRelayTrace = process.env.WA_POC_RELAY_TRACE === '1'
	const sock = makeMessagesSocket(config)
	const {
		ev,
		authState,
		ws,
		messageMutex,
		receiptMutex,
		notificationMutex,
		appStatePatchMutex,
		signalRepository,
		query,
		upsertMessage,
		resyncAppState,
		onUnexpectedError,
		assertSessions,
		sendNode,
		relayMessage,
		getUSyncDevices,
		getSelectiveRelayContext,
		getSelectiveSentMessage,
		getMetaAiPromptSecret,
		sendReceipt,
		uploadPreKeys,
		sendPeerDataOperationMessage,
		getLidForPn,
		cacheLidMapping,
		tcTokenStorageJid,
		trackTcTokenJid,
		flushTcTokenIndex,
		reissueTcTokenAfterIdentityChange,
		scheduleTcTokenPrune,
		cancelTcTokenPrune,
		userDevicesCache
	} = sock

	const podeRecuperarStaleAddressing = makeStaleAddressingGuard({
		janelaMs: 10 * 60_000,
		rajadaMs: 30_000,
		maxPorCiclo: 5,
		maxGrupos: 10
	})

	const podeAtualizarGrupo = makeGroupRefreshThrottle({ intervaloMs: 30_000, maxGrupos: 5_000 })

	/** quem guarda metadata do grupo descarta a cópia velha (limitSharing pode ter mudado) */
	const pedirAtualizacaoDoGrupo = (jid: string) => {
		if (podeAtualizarGrupo(jid)) {
			ev.emit('groups.update', [{ id: jid }])
		}
	}

	/**
	 * Ack 421: o grupo recusa todo envio até a lista de destinatários e a sender key serem refeitas. O reenvio
	 * zera a memória de SKDM dentro da transação do envio (um envio concorrente não regrava o map antigo por cima)
	 * e usa metadata e devices novos; o groups.update faz quem guarda metadata do grupo descartar a cópia velha.
	 * Envio seletivo não é reenviado: sem o filtro original iria para o grupo inteiro.
	 */
	const recoverStaleAddressing = async (jid: string, id: string) => {
		const msg = getSelectiveRelayContext(jid, id) ? undefined : await getMessage({ remoteJid: jid, fromMe: true, id })
		if (!podeReenviarAposStaleAddressing(msg)) {
			logger.warn({ jid, id }, 'ack 421: mensagem fora do cache, seletiva ou com atributos próprios; sem reenvio')
			pedirAtualizacaoDoGrupo(jid)
			return
		}

		const ciclo = podeRecuperarStaleAddressing(jid)
		if (!ciclo) {
			logger.warn({ jid, id }, 'ack 421 repetido no grupo dentro da janela; sem nova recuperação')
			pedirAtualizacaoDoGrupo(jid)
			return
		}

		if (ciclo === 'novo') {
			ev.emit('groups.update', [{ id: jid }])
		}

		await relayMessage(jid, msg!, {
			messageId: id,
			useCachedGroupMetadata: ciclo === 'rajada',
			useUserDevicesCache: false,
			resetSenderKeyMemory: true
		})
		logger.warn({ jid, id, ciclo }, 'ack 421: mensagem reenviada')
	}

	/** lista de devices mudou: invalida o cache do dono e apaga a sessão dos devices removidos */
	const handleDevicesNotification = async (node: BinaryNode, child: BinaryNode, devices: BinaryNode[]) => {
		const owners = new Set<string>()
		const ids = [node.attrs.from, node.attrs.lid, child.attrs.jid, child.attrs.lid]
		for (const d of devices) {
			ids.push(d.attrs.jid, d.attrs.lid)
		}

		for (const jid of ids) {
			if (jid) {
				const owner = jidNormalizedUser(jid)
				owners.add(owner)
				const lid = caches.lidCache.get(owner)
				if (lid) {
					owners.add(jidNormalizedUser(lid))
				}
			}
		}

		for (const owner of owners) {
			userDevicesCache.del(owner)
		}

		if (child.tag === 'remove') {
			const removed = devices.map(d => d.attrs.jid).filter(Boolean)
			if (removed.length) {
				await authState.keys.set({
					session: Object.fromEntries(removed.map(jid => [signalRepository.jidToSignalProtocolAddress(jid), null]))
				})
				logger.debug({ removed }, 'sessões de devices removidos apagadas')
			}
		}
	}

	/** this mutex ensures that each retryRequest will wait for the previous one to finish */
	const retryMutex = makeMutex()
	/** reenvio por retry receipt: 2 IQs e um relay; fora do mutex de recibo para não travar os outros */
	const resendMutex = makeMutex()
	/** bundle de retry por autor numa janela curta: 50 mensagens sem SKDM viravam 50 IQs e 50 prekeys */
	const recentForcedSessions = new BoundedTtlMap<string, true>(5_000, 10_000)

	const RETRY_PER_PARTICIPANT_MAX = 3
	const RETRY_PER_PARTICIPANT_WINDOW_MS = 10 * 60 * 1000
	const participantRetryCache = new Map<string, { count: number; expiresAt: number; warned: boolean }>()
	const shouldSkipParticipantRetry = (participant: string) => {
		const now = Date.now()
		const entry = participantRetryCache.get(participant)
		if (!entry || now >= entry.expiresAt) {
			const expiresAt = now + RETRY_PER_PARTICIPANT_WINDOW_MS
			participantRetryCache.set(participant, { count: 1, expiresAt, warned: false })
			const cleanupTimer = setTimeout(() => {
				if (participantRetryCache.get(participant)?.expiresAt === expiresAt) {
					participantRetryCache.delete(participant)
				}
			}, RETRY_PER_PARTICIPANT_WINDOW_MS)
			cleanupTimer.unref()
			return { skip: false, warn: false }
		}

		entry.count++
		const skip = entry.count > RETRY_PER_PARTICIPANT_MAX
		const warn = skip && !entry.warned
		if (warn) entry.warned = true
		return { skip, warn }
	}

	/** cache criado aqui é fechado no fim do socket; o injetado pelo chamador é dele */
	const ownCache = (provided: CacheStore | undefined, stdTTL: number): CacheStore => {
		if (provided) {
			return provided
		}

		const cache = new NodeCache<any>({ stdTTL, useClones: false })
		sock.onSocketEnd(() => cache.close())
		return cache
	}

	const msgRetryCache = ownCache(config.msgRetryCounterCache, DEFAULT_CACHE_TTLS.MSG_RETRY)
	const callOfferCache = ownCache(config.callOfferCache, DEFAULT_CACHE_TTLS.CALL_OFFER)
	const placeholderResendCache = config.placeholderResendCache || sock.placeholderResendCache

	let sendActiveReceipts = false

	const sendMessageAck = async (node: BinaryNode, errorCode?: number) => {
		const stanza = buildAckStanza(node, errorCode, authState.creds.me?.id)
		if (!stanza) {
			logger.warn({ tag: node.tag, attrs: node.attrs }, 'skipping ack: missing id/from')
			return
		}

		logger.debug({ recv: { tag: node.tag, attrs: node.attrs }, sent: stanza.attrs }, 'sent ack')
		await sendNode(stanza)
	}

	const rejectCall = async (callId: string, callFrom: string) => {
		const stanza: BinaryNode = {
			tag: 'call',
			attrs: {
				from: authState.creds.me!.id,
				to: callFrom
			},
			content: [
				{
					tag: 'reject',
					attrs: {
						'call-id': callId,
						'call-creator': callFrom,
						count: '0'
					},
					content: undefined
				}
			]
		}
		await query(stanza)
	}

	const sendRetryRequest = async (node: BinaryNode, forceIncludeKeys = false, retryReason?: string) => {
		const { fullMessage, author } = decodeMessageNode(node, authState.creds.me!.id, authState.creds.me!.lid || '')
		const { key: msgKey } = fullMessage
		const msgId = msgKey.id!

		const key = `${msgId}:${msgKey?.participant}`
		let retryCount = msgRetryCache.get<number>(key) || 0
		if (retryCount >= maxMsgRetryCount) {
			logger.debug({ retryCount, msgId }, 'reached retry limit, clearing')
			msgRetryCache.del(key)
			return
		}

		retryCount += 1
		msgRetryCache.set(key, retryCount)

		const { account, signedPreKey, signedIdentityKey: identityKey } = authState.creds

		if (retryCount >= 4) {
			const pdoKey: WAMessageKey = {
				remoteJid: jidNormalizedUser(msgKey.remoteJid!),
				id: msgKey.id,
				fromMe: msgKey.fromMe,
				...(msgKey.participant ? { participant: jidNormalizedUser(msgKey.participant) } : {})
			}
			requestPlaceholderResend(pdoKey).catch(err => {
				logger.debug({ err, msgKey }, 'sendRetryRequest: falha ao solicitar placeholder resend para celular')
			})
		}

		const deviceIdentity = encodeSignedDeviceIdentity(account!, true)
		await authState.keys.transaction(async () => {
			const receipt: BinaryNode = {
				tag: 'receipt',
				attrs: {
					id: msgId,
					type: 'retry',
					to: node.attrs.from
				},
				content: [
					{
						tag: 'retry',
						attrs: {
							count: retryCount.toString(),
							id: node.attrs.id,
							t: node.attrs.t,
							v: '1',
							// sem o motivo o remetente reenvia o mesmo skmsg e o decrypt falha de novo:
							// error=1 pede redistribuição da sender key, error=3 pede novo bundle de pre-key
							...(retryReason ? { error: retryReason } : {})
						}
					},
					{
						tag: 'registration',
						attrs: {},
						content: encodeBigEndian(authState.creds.registrationId)
					}
				]
			}

			if (node.attrs.recipient) {
				receipt.attrs.recipient = node.attrs.recipient
			}

			if (node.attrs.participant) {
				receipt.attrs.participant = node.attrs.participant
			}

			const authorJid = jidNormalizedUser(author)
			// janela por device: cada device tem a própria sessão e precisa do próprio bundle
			// um bundle por autor na janela: o primeiro recibo leva <keys> e o remetente refaz a sessão; os
			// seguintes reenviam já com ela. Antes eram uma prekey nova, um creds.update e um IQ por mensagem.
			// A mesma one-time prekey em vários recibos não serve: a segunda sessão montada com ela falharia.
			if (retryCount <= 2 && forceIncludeKeys && !recentForcedSessions.has(author)) {
				recentForcedSessions.set(author, true)
				await assertSessions([authorJid], true)

				const { update, preKeys } = await getNextPreKeys(authState, 1)

				const [keyId] = Object.keys(preKeys)
				const key = preKeys[+keyId]

				const content = receipt.content! as BinaryNode[]
				content.push({
					tag: 'keys',
					attrs: {},
					content: [
						{ tag: 'type', attrs: {}, content: Buffer.from(KEY_BUNDLE_TYPE) },
						{ tag: 'identity', attrs: {}, content: identityKey.public },
						xmppPreKey(key, +keyId),
						xmppSignedPreKey(signedPreKey),
						{ tag: 'device-identity', attrs: {}, content: deviceIdentity }
					]
				})

				ev.emit('creds.update', update)
			}

			await sendNode(receipt)

			logger.info({ msgAttrs: node.attrs, retryCount }, 'sent retry receipt')
		})
	}

	const handleEncryptNotification = async (node: BinaryNode) => {
		const from = node.attrs.from
		if (from === S_WHATSAPP_NET) {
			const countChild = getBinaryNodeChild(node, 'count')
			if (!countChild) {
				logger.info({ node }, 'unknown encrypt notification from server')
				return
			}

			const count = +countChild.attrs.value
			const shouldUploadMorePreKeys = count < MIN_PREKEY_COUNT

			logger.debug({ count, shouldUploadMorePreKeys }, 'recv pre-key count')
			if (shouldUploadMorePreKeys) {
				await uploadPreKeys()
			}
		} else {
			const identityNode = getBinaryNodeChild(node, 'identity')
			if (identityNode) {
				logger.info({ jid: from }, 'identity changed')
				// signal sobrescreve a identidade sozinho, mas o tctoken que emitimos pra esse
				// contato morre junto com a identidade antiga — reemite pra não tomar 463 depois
				void reissueTcTokenAfterIdentityChange(from)
			} else {
				logger.info({ node }, 'unknown encrypt notification')
			}
		}
	}

	const handleGroupNotification = (
		participant: string,
		child: BinaryNode,
		msg: Partial<proto.IWebMessageInfo>,
		groupJid: string
	) => {
		const participantJid = getBinaryNodeChild(child, 'participant')?.attrs?.jid || participant
		switch (child?.tag) {
			case 'create':
				const metadata = extractGroupMetadata(child)

				msg.messageStubType = WAMessageStubType.GROUP_CREATE
				msg.messageStubParameters = [metadata.subject]
				msg.key = { participant: metadata.owner }

				ev.emit('chats.upsert', [
					{
						id: metadata.id,
						name: metadata.subject,
						conversationTimestamp: metadata.creation
					}
				])
				ev.emit('groups.upsert', [
					{
						...metadata,
						author: participant
					}
				])
				break
			case 'ephemeral':
			case 'not_ephemeral':
				msg.message = {
					protocolMessage: {
						type: proto.Message.ProtocolMessage.Type.EPHEMERAL_SETTING,
						ephemeralExpiration: +(child.attrs.expiration || 0)
					}
				}
				break
			case 'modify':
				const oldNumber = getBinaryNodeChildren(child, 'participant').map(p => p.attrs.jid)
				msg.messageStubParameters = oldNumber || []
				msg.messageStubType = WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER
				break
			case 'promote':
			case 'demote':
			case 'remove':
			case 'add':
			case 'leave':
				const stubType = `GROUP_PARTICIPANT_${child.tag.toUpperCase()}`
				msg.messageStubType = WAMessageStubType[stubType]

				const participants = getBinaryNodeChildren(child, 'participant').map(p => p.attrs.jid)
				if (
					participants.length === 1 &&
					// if recv. "remove" message and sender removed themselves
					// mark as left
					areJidsSameUser(participants[0], participant) &&
					child.tag === 'remove'
				) {
					msg.messageStubType = WAMessageStubType.GROUP_PARTICIPANT_LEAVE
				}

				msg.messageStubParameters = participants
				break
			case 'subject':
				msg.messageStubType = WAMessageStubType.GROUP_CHANGE_SUBJECT
				msg.messageStubParameters = [child.attrs.subject]
				break
			case 'description':
				const description = getBinaryNodeChild(child, 'body')?.content?.toString()
				msg.messageStubType = WAMessageStubType.GROUP_CHANGE_DESCRIPTION
				msg.messageStubParameters = description ? [description] : undefined
				break
			case 'announcement':
			case 'not_announcement':
				msg.messageStubType = WAMessageStubType.GROUP_CHANGE_ANNOUNCE
				msg.messageStubParameters = [child.tag === 'announcement' ? 'on' : 'off']
				break
			case 'locked':
			case 'unlocked':
				msg.messageStubType = WAMessageStubType.GROUP_CHANGE_RESTRICT
				msg.messageStubParameters = [child.tag === 'locked' ? 'on' : 'off']
				break
			case 'invite':
				msg.messageStubType = WAMessageStubType.GROUP_CHANGE_INVITE_LINK
				msg.messageStubParameters = [child.attrs.code]
				break
			case 'member_add_mode':
				const addMode = child.content
				if (addMode) {
					msg.messageStubType = WAMessageStubType.GROUP_MEMBER_ADD_MODE
					msg.messageStubParameters = [addMode.toString()]
				}

				break
			case 'membership_approval_mode':
				const approvalMode = getBinaryNodeChild(child, 'group_join')
				if (approvalMode) {
					msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_MODE
					msg.messageStubParameters = [approvalMode.attrs.state]
				}

				break
			case 'created_membership_requests':
				msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD
				msg.messageStubParameters = [participantJid, 'created', child.attrs.request_method]
				break
			case 'revoked_membership_requests':
				const isDenied = areJidsSameUser(participantJid, participant)
				msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD
				msg.messageStubParameters = [participantJid, isDenied ? 'revoked' : 'rejected']
				break
			default:
				if (child?.tag && isJidGroup(groupJid)) {
					pedirAtualizacaoDoGrupo(groupJid)
				}

				break
		}
	}

	const processNotification = async (node: BinaryNode) => {
		const result: Partial<proto.IWebMessageInfo> = {}
		const [child] = getAllBinaryNodeChildren(node)
		const nodeType = node.attrs.type
		const from = jidNormalizedUser(node.attrs.from)

		switch (nodeType) {
			case 'privacy_token': {
				const senderPn = node.attrs.sender_pn || (isJidUser(node.attrs.from) ? node.attrs.from : undefined)
				const senderLid = node.attrs.sender_lid || (isLidUser(node.attrs.from) ? node.attrs.from : undefined)
				cacheLidMapping(senderPn, senderLid)

				const fallbackJid = senderLid || tcTokenStorageJid(from)
				const storedJids = await storeTcTokensFromIqResult({
					result: node,
					fallbackJid,
					keys: authState.keys,
					resolveLid: getLidForPn,
					onNewJidStored: trackTcTokenJid
				})

				for (const { attrs, content } of getBinaryNodeChildren(child, 'token')) {
					ev.emit('chats.update', [{ id: attrs.jid, tcToken: content as Buffer }])
				}

				for (const storageJid of storedJids) {
					logger.info({ event: 'tc_token_received', from, storageJid }, 'tc token recebido e persistido')
				}
				break
			}
			case 'newsletter':
				await handleNewsletterNotification(node)
				break
			case 'mex':
				await handleMexNewsletterNotification(node)
				break
			case 'w:gp2':
				handleGroupNotification(node.attrs.participant, child, result, from)
				break
			case 'mediaretry':
				const event = decodeMediaRetryNode(node)
				ev.emit('messages.media-update', [event])
				break
			case 'encrypt':
				await handleEncryptNotification(node)
				break
			case 'devices':
				const devices = getBinaryNodeChildren(child, 'device')
				if (areJidsSameUser(child.attrs.jid, authState.creds.me!.id)) {
					const deviceJids = devices.map(d => d.attrs.jid)
					logger.info({ deviceJids }, 'got my own devices')
				}

				await handleDevicesNotification(node, child, devices)
				break
			case 'server_sync':
				const updates = getBinaryNodeChildren(node, 'collection')
				if (updates.length > 0) {
					// Bot multi-tenant não precisa de blocklist local; ignorar para evitar
					// loops de "rate-overlimit" em contas com muitos bloqueios acumulados.
					const SKIP_COLLECTIONS: ReadonlySet<WAPatchName> = new Set(['critical_unblock_low'])

					const collectionNames = updates
						.map(item => item.attrs.name as WAPatchName)
						.filter(name => !SKIP_COLLECTIONS.has(name))

					if (collectionNames.length === 0) {
						logger.debug({ skipped: updates.map(u => u.attrs.name) }, 'server_sync ignored (all collections skipped)')
						break
					}

					try {
						await appStatePatchMutex.mutex(() => resyncAppState(collectionNames, false))
					} catch (error: any) {
						logger.info({ error: error?.message, collections: collectionNames }, 'failed to server_sync state')
					}
				}

				break
			case 'picture':
				const setPicture = getBinaryNodeChild(node, 'set')
				const delPicture = getBinaryNodeChild(node, 'delete')

				ev.emit('contacts.update', [
					{
						id: jidNormalizedUser(node?.attrs?.from) || (setPicture || delPicture)?.attrs?.hash || '',
						imgUrl: setPicture ? 'changed' : 'removed'
					}
				])

				if (isJidGroup(from)) {
					const node = setPicture || delPicture
					result.messageStubType = WAMessageStubType.GROUP_CHANGE_ICON

					if (setPicture) {
						result.messageStubParameters = [setPicture.attrs.id]
					}

					result.participant = node?.attrs.author
					result.key = {
						...(result.key || {}),
						participant: setPicture?.attrs.author
					}
				}

				break
			case 'account_sync':
				if (child.tag === 'disappearing_mode') {
					const newDuration = +child.attrs.duration
					const timestamp = +child.attrs.t

					logger.info({ newDuration }, 'updated account disappearing mode')

					ev.emit('creds.update', {
						accountSettings: {
							...authState.creds.accountSettings,
							defaultDisappearingMode: {
								ephemeralExpiration: newDuration,
								ephemeralSettingTimestamp: timestamp
							}
						}
					})
				} else if (child.tag === 'blocklist') {
					const blocklists = getBinaryNodeChildren(child, 'item')

					for (const { attrs } of blocklists) {
						const blocklist = [attrs.jid]
						const type = attrs.action === 'block' ? 'add' : 'remove'
						ev.emit('blocklist.update', { blocklist, type })
					}
				}

				break
			case 'link_code_companion_reg':
				const linkCodeCompanionReg = getBinaryNodeChild(node, 'link_code_companion_reg')
				const ref = toRequiredBuffer(getBinaryNodeChildBuffer(linkCodeCompanionReg, 'link_code_pairing_ref'))
				const primaryIdentityPublicKey = toRequiredBuffer(
					getBinaryNodeChildBuffer(linkCodeCompanionReg, 'primary_identity_pub')
				)
				const primaryEphemeralPublicKeyWrapped = toRequiredBuffer(
					getBinaryNodeChildBuffer(linkCodeCompanionReg, 'link_code_pairing_wrapped_primary_ephemeral_pub')
				)
				const codePairingPublicKey = await decipherLinkPublicKey(primaryEphemeralPublicKeyWrapped)
				const companionSharedKey = Curve.sharedKey(
					authState.creds.pairingEphemeralKeyPair.private,
					codePairingPublicKey
				)
				const random = randomBytes(32)
				const linkCodeSalt = randomBytes(32)
				const linkCodePairingExpanded = await hkdf(companionSharedKey, 32, {
					salt: linkCodeSalt,
					info: 'link_code_pairing_key_bundle_encryption_key'
				})
				const encryptPayload = Buffer.concat([
					Buffer.from(authState.creds.signedIdentityKey.public),
					primaryIdentityPublicKey,
					random
				])
				const encryptIv = randomBytes(12)
				const encrypted = aesEncryptGCM(encryptPayload, linkCodePairingExpanded, encryptIv, Buffer.alloc(0))
				const encryptedPayload = Buffer.concat([linkCodeSalt, encryptIv, encrypted])
				const identitySharedKey = Curve.sharedKey(authState.creds.signedIdentityKey.private, primaryIdentityPublicKey)
				const identityPayload = Buffer.concat([companionSharedKey, identitySharedKey, random])
				authState.creds.advSecretKey = (await hkdf(identityPayload, 32, { info: 'adv_secret' })).toString('base64')
				await query({
					tag: 'iq',
					attrs: {
						to: S_WHATSAPP_NET,
						type: 'set',
						id: sock.generateMessageTag(),
						xmlns: 'md'
					},
					content: [
						{
							tag: 'link_code_companion_reg',
							attrs: {
								jid: authState.creds.me!.id,
								stage: 'companion_finish'
							},
							content: [
								{
									tag: 'link_code_pairing_wrapped_key_bundle',
									attrs: {},
									content: encryptedPayload
								},
								{
									tag: 'companion_identity_public',
									attrs: {},
									content: authState.creds.signedIdentityKey.public
								},
								{
									tag: 'link_code_pairing_ref',
									attrs: {},
									content: ref
								}
							]
						}
					]
				})
				authState.creds.registered = true
				ev.emit('creds.update', authState.creds)
		}

		if (Object.keys(result).length) {
			return result
		}
	}

	async function decipherLinkPublicKey(data: Uint8Array | Buffer) {
		const buffer = toRequiredBuffer(data)
		const salt = buffer.slice(0, 32)
		const secretKey = await derivePairingCodeKey(authState.creds.pairingCode!, salt)
		const iv = buffer.slice(32, 48)
		const payload = buffer.slice(48, 80)
		return aesDecryptCTR(payload, secretKey, iv)
	}

	function toRequiredBuffer(data: Uint8Array | Buffer | undefined) {
		if (data === undefined) {
			throw new Boom('Invalid buffer', { statusCode: 400 })
		}

		return data instanceof Buffer ? data : Buffer.from(data)
	}

	const willSendMessageAgain = (id: string, participant: string) => {
		const key = `${id}:${participant}`
		const retryCount = msgRetryCache.get<number>(key) || 0
		return retryCount < maxMsgRetryCount
	}

	const updateSendMessageAgainCount = (id: string, participant: string) => {
		const key = `${id}:${participant}`
		const newValue = (msgRetryCache.get<number>(key) || 0) + 1
		msgRetryCache.set(key, newValue)
	}

	const sendMessagesAgain = async (
		key: proto.IMessageKey,
		ids: string[],
		retryNode: BinaryNode,
		receiptNode: BinaryNode
	) => {
		// todo: implement a cache to store the last 256 sent messages (copy whatsmeow)
		const remoteJid = key.remoteJid!
		const msgs = await Promise.all(
			ids.map(async id => (await getMessage({ ...key, id })) || getSelectiveSentMessage(remoteJid, id))
		)
		const participant = key.participant || remoteJid
		// device zumbi pede retry em TODA mensagem (2 IQs + processingMutex bloqueado
		// por retry) e nunca converge; após 3 retries em 10min, ignora os próximos
		const participantRetry = shouldSkipParticipantRetry(participant)
		if (participantRetry.skip) {
			if (participantRetry.warn) {
				logger.warn({ participant, ids }, 'retry ignorado: participante excedeu limite de retries (device zumbi?)')
			}
			return
		}

		// if it's the primary jid sending the request
		// just re-send the message to everyone
		// prevents the first message decryption failure
		const sendToAll = !jidDecode(participant)?.device
		const participantUser = jidDecode(jidNormalizedUser(participant))?.user
		const selectiveContexts = ids.map(id =>
			isJidGroup(remoteJid) ? getSelectiveRelayContext(remoteJid, id) : undefined
		)
		const hasRetryableMessage = selectiveContexts.some(
			context => !context || (!!participantUser && context.allowedUsers.includes(participantUser))
		)
		if (!hasRetryableMessage) {
			logger.info({ remoteJid, participant, ids }, 'ignorando retry sem mensagens acessíveis ao participante')
			return
		}

		// Reestabelece a sessão com quem pediu o retry, senão reenviamos com a MESMA
		// sessão que o outro lado não conseguiu decriptar e o loop nunca fecha.
		// Preferência: bundle de chaves que veio dentro do próprio retry receipt
		// (portado do upstream v7); fallback: força fetch de prekey bundle via usync.
		let injectedFromBundle = false
		const bundle = extractE2ESessionFromRetryReceipt(receiptNode)
		if (bundle) {
			try {
				await signalRepository.injectE2ESession({ jid: participant, session: bundle })
				injectedFromBundle = true
				logger.debug({ participant }, 'injected session from retry receipt key bundle')
			} catch (error) {
				logger.warn({ error, participant }, 'failed to inject session from retry receipt')
			}
		}

		if (!injectedFromBundle) {
			try {
				await assertSessions([participant], true)
			} catch (error) {
				logger.warn({ error, participant }, 'failed to assert session for retry')
			}
		}

		if (isJidGroup(remoteJid)) {
			// remove só quem pediu o retry; zerar o grupo inteiro redistribui o SKDM
			// pra todos a cada retry (loop infinito com device zumbi)
			const mem = (await authState.keys.get('sender-key-memory', [remoteJid]))[remoteJid]
			if (mem && mem[participant]) {
				delete mem[participant]
				await authState.keys.set({ 'sender-key-memory': { [remoteJid]: mem } })
			}
		}

		logger.debug({ participant, sendToAll }, 'forced new session for retry recp')

		for (const [i, msg] of msgs.entries()) {
			if (msg) {
				const selectiveContext = selectiveContexts[i]
				if (selectiveContext) {
					if (!participantUser || !selectiveContext.allowedUsers.includes(participantUser)) {
						logger.info(
							{ remoteJid, participant, messageId: ids[i] },
							'ignorando retry de participante sem acesso ao relay seletivo'
						)
						continue
					}
				}
				updateSendMessageAgainCount(ids[i], participant)
				let retryParticipants = [participant]
				if (selectiveContext && sendToAll) {
					// Receipts do device primário às vezes chegam sem o sufixo do device. Nesse caso,
					// atualiza a lista e recupera todos os devices daquela conta autorizada.
					const freshDevices = await getUSyncDevices([jidNormalizedUser(participant)], false, false)
					retryParticipants = freshDevices.map(device => {
						const server = jidDecode(device.jid)?.server || jidDecode(participant)?.server || 'lid'
						return jidEncode(device.user, server, device.device)
					})
					if (!retryParticipants.length) retryParticipants = [participant]
				}

				for (const retryParticipant of [...new Set(retryParticipants)]) {
					const msgRelayOpts: MessageRelayOptions = {
						messageId: ids[i],
						isretry: true,
						decryptFailHide: selectiveContext?.decryptFailHide,
						useUserDevicesCache: false,
						participant: {
							jid: retryParticipant,
							count: +retryNode.attrs.count
						}
					}
					await relayMessage(key.remoteJid!, msg, msgRelayOpts)
				}
			} else {
				logger.debug({ jid: key.remoteJid, id: ids[i] }, 'recv retry request, but message not available')
			}
		}
	}

	const handleReceipt = async (node: BinaryNode) => {
		const { attrs, content } = node
		if (pocRelayTrace) {
			logger.info(
				{
					id: attrs.id,
					from: attrs.from,
					participant: attrs.participant,
					recipient: attrs.recipient,
					type: attrs.type,
					childTags: Array.isArray(content) ? content.map(child => child.tag) : []
				},
				'[POC relay trace] inbound receipt'
			)
		}
		if (!attrs.from || !attrs.id) {
			logger.warn({ tag: node.tag, attrs }, 'ignoring receipt with missing id/from')
			await sendMessageAck(node)
			return
		}

		// ninguém consome message-receipt.update/messages.update: recibo comum só precisa do ack
		if (skipReceiptEvents && attrs.type !== 'retry') {
			await sendMessageAck(node)
			return
		}

		const isLid = isLidUser(attrs.from)
		const isNodeFromMe = areJidsSameUser(
			attrs.participant || attrs.from,
			isLid ? authState.creds.me?.lid : authState.creds.me?.id
		)
		const remoteJid = !isNodeFromMe || isJidGroup(attrs.from) ? attrs.from : attrs.recipient
		const fromMe = !attrs.recipient || ((attrs.type === 'retry' || attrs.type === 'sender') && isNodeFromMe)

		const key: proto.IMessageKey = {
			remoteJid,
			id: '',
			fromMe,
			participant: attrs.participant
		}

		if (remoteJid && shouldIgnoreJid(remoteJid) && remoteJid !== '@s.whatsapp.net') {
			logger.debug({ remoteJid }, 'ignoring receipt from jid')
			await sendMessageAck(node)
			return
		}

		const ids = [attrs.id]
		if (Array.isArray(content)) {
			const items = getBinaryNodeChildren(content[0], 'item')
			ids.push(...items.map(i => i.attrs.id))
		}

		try {
			await receiptMutex.mutex(async () => {
				const status = getStatusFromReceiptType(attrs.type)
				if (
					typeof status !== 'undefined' &&
					// basically, we only want to know when a message from us has been delivered to/read by the other person
					// or another device of ours has read some messages
					(status >= proto.WebMessageInfo.Status.SERVER_ACK || !isNodeFromMe)
				) {
					if (isJidGroup(remoteJid) || isJidStatusBroadcast(remoteJid)) {
						if (attrs.participant) {
							const updateKey: keyof MessageUserReceipt =
								status === proto.WebMessageInfo.Status.DELIVERY_ACK ? 'receiptTimestamp' : 'readTimestamp'
							const receiptTs = attrs.t ? +attrs.t : unixTimestampSeconds()
							ev.emit(
								'message-receipt.update',
								ids.map(id => ({
									key: { ...key, id },
									receipt: {
										userJid: jidNormalizedUser(attrs.participant),
										[updateKey]: receiptTs
									}
								}))
							)
						}
					} else {
						ev.emit(
							'messages.update',
							ids.map(id => ({
								key: { ...key, id },
								update: { status }
							}))
						)
					}
				}
			})

			if (attrs.type === 'retry') {
				// correctly set who is asking for the retry
				key.participant = key.participant || attrs.from
				const retryNode = getBinaryNodeChild(node, 'retry')
				if (!retryNode) {
					logger.warn({ attrs, key }, 'retry receipt without <retry> child, skipping resend')
				} else if (willSendMessageAgain(ids[0], key.participant)) {
					if (key.fromMe) {
						await resendMutex.mutex(async () => {
							try {
								logger.debug({ attrs, key }, 'recv retry request')
								await sendMessagesAgain(key, ids, retryNode, node)
							} catch (error) {
								logger.error({ key, ids, trace: error.stack }, 'error in sending message again')
							}
						})
					} else {
						logger.info({ attrs, key }, 'recv retry for not fromMe message')
					}
				} else {
					logger.info({ attrs, key }, 'will not send message again, as sent too many times')
				}
			}
		} finally {
			await sendMessageAck(node)
		}
	}

	const handleNotification = async (node: BinaryNode) => {
		const remoteJid = node.attrs.from
		if (shouldIgnoreJid(remoteJid) && remoteJid !== '@s.whatsapp.net') {
			logger.debug({ remoteJid, id: node.attrs.id }, 'ignored notification')
			await sendMessageAck(node)
			return
		}

		try {
			await notificationMutex.mutex(async () => {
				const msg = await processNotification(node)
				if (msg) {
					const fromMe = areJidsSameUser(node.attrs.participant || remoteJid, authState.creds.me!.id)
					msg.key = {
						remoteJid,
						fromMe,
						participant: node.attrs.participant,
						id: node.attrs.id,
						...(msg.key || {})
					}
					msg.participant ??= node.attrs.participant
					msg.messageTimestamp = +node.attrs.t

					const fullMsg = proto.WebMessageInfo.fromObject(msg)
					await upsertMessage(fullMsg, 'append')
				}
			})
		} finally {
			await sendMessageAck(node)
		}
	}

	const shouldSkipPlaceholderResend = (node: BinaryNode): boolean => {
		const subtype = node.attrs.subtype
		if (
			subtype === 'bot_unavailable_fanout' ||
			subtype === 'hosted_unavailable_fanout' ||
			subtype === 'view_once_unavailable_fanout'
		) {
			return true
		}
		const unavailable = getBinaryNodeChild(node, 'unavailable')
		if (!unavailable) {
			return false
		}
		if (getBinaryNodeChild(node, 'bot')) {
			return true
		}
		if (unavailable.attrs.hosted === 'true') {
			return true
		}
		if (unavailable.attrs.type === 'view_once') {
			return true
		}
		const timestamp = Number(node.attrs.t || Date.now() / 1000)
		if (Number.isFinite(timestamp)) {
			const ageSeconds = Date.now() / 1000 - timestamp
			if (ageSeconds > 14 * 24 * 3600) {
				return true
			}
		}
		return false
	}

	const buildPlaceholderResendKey = (node: BinaryNode): WAMessageKey => {
		const meId = authState.creds.me?.id || ''
		const meLid = authState.creds.me?.lid || ''
		const author = node.attrs.participant || node.attrs.from
		const fromMe = areJidsSameUser(author, meId) || (!!meLid && areJidsSameUser(author, meLid))
		const isGroup = isJidGroup(node.attrs.from) || isJidStatusBroadcast(node.attrs.from)
		const chatJid = fromMe && !isGroup ? node.attrs.recipient || node.attrs.from : node.attrs.from

		return {
			remoteJid: jidNormalizedUser(chatJid),
			id: node.attrs.id,
			fromMe,
			...(!fromMe && isGroup && node.attrs.participant
				? { participant: jidNormalizedUser(node.attrs.participant) }
				: {})
		}
	}

	const requestPlaceholderResend = async (messageKey: WAMessageKey): Promise<string | undefined> => {
		if (!authState.creds.me?.id) {
			throw new Boom('Not authenticated')
		}

		const msgId = messageKey?.id!
		if (placeholderResendCache.get(msgId)) {
			logger.debug({ messageKey }, 'already requested resend')
			return
		} else {
			placeholderResendCache.set(msgId, true)
		}

		const normalizedKey: WAMessageKey = {
			remoteJid: jidNormalizedUser(messageKey.remoteJid!),
			id: messageKey.id,
			fromMe: messageKey.fromMe,
			...(messageKey.participant ? { participant: jidNormalizedUser(messageKey.participant) } : {})
		}

		const pdoMessage: proto.Message.IPeerDataOperationRequestMessage = {
			placeholderMessageResendRequest: [
				{
					messageKey: normalizedKey
				}
			],
			peerDataOperationRequestType: proto.Message.PeerDataOperationRequestType.PLACEHOLDER_MESSAGE_RESEND
		}

		try {
			const id = await sendPeerDataOperationMessage(pdoMessage)
			// 120s: celular lento ou em economia de energia ainda responde; depois disso libera novo pedido
			setTimeout(() => {
				if (placeholderResendCache.get(msgId)) {
					logger.debug({ messageKey }, 'PDO message sem resposta apos 120s')
					placeholderResendCache.del(msgId)
				}
			}, 120_000).unref()
			return id
		} catch (err) {
			placeholderResendCache.del(msgId)
			throw err
		}
	}

	/** chunk da Meta AI: AES-GCM com chave derivada do messageSecret do prompt, fora do Signal */
	const handleBotChunk = (node: BinaryNode) => {
		const chunk = parseBotChunkNode(node, authState.creds.me?.lid, authState.creds.me?.id)
		if (!chunk) {
			logger.debug({ id: node.attrs.id }, 'msmsg sem <bot>, ignorado')
			return
		}

		try {
			const { encIv, encPayload } = proto.MessageSecretMessage.decode(chunk.payload)
			const { targetMessageId } = chunk
			const parentMessageSecret = targetMessageId ? getMetaAiPromptSecret(targetMessageId) : undefined
			if (!encIv || !encPayload || !targetMessageId || !parentMessageSecret) {
				logger.debug({ id: node.attrs.id, targetMessageId }, 'chunk de bot sem prompt conhecido, ignorado')
				return
			}

			const message = proto.Message.decode(
				decryptBotChunk({
					parentMessageSecret,
					saltId: chunk.saltId,
					targetSenderJid: chunk.targetSenderJid,
					authorJid: chunk.authorJid,
					encIv,
					encPayload
				})
			)
			ev.emit('messages.bot-chunk', {
				key: { remoteJid: node.attrs.from, fromMe: false, id: node.attrs.id },
				targetMessageId,
				editType: chunk.editType,
				editTargetId: chunk.editTargetId,
				message
			})
		} catch (err) {
			logger.warn({ err, id: node.attrs.id, editType: chunk.editType }, 'falha ao decifrar chunk de bot')
		}
	}

	const handleMessage = async (node: BinaryNode) => {
		let acked = false
		const ack = async (errorCode?: number) => {
			if (acked) {
				return
			}

			acked = true
			await sendMessageAck(node, errorCode)
		}

		try {
			// antes do shouldIgnoreJid: os consumidores ignoram `@bot`, e o chunk só decifra se o prompt for nosso
			if (getBinaryNodeChildren(node, 'enc').some(enc => enc.attrs.type === 'msmsg')) {
				handleBotChunk(node)
				// só para o bot: em grupo a resposta a quem invocou a Meta AI chega para todos os membros
				if (isJidMetaIa(node.attrs.from)) {
					await sendReceipt(node.attrs.from, undefined, [node.attrs.id], sendActiveReceipts ? undefined : 'inactive').catch(
						err => logger.warn({ err, id: node.attrs.id }, 'falha ao enviar recibo do chunk')
					)
				}

				return
			}

			if (shouldIgnoreJid(node.attrs.from) && node.attrs.from !== '@s.whatsapp.net') {
				logger.debug({ key: node.attrs.key }, 'ignored message')
				return
			}

			// dentro do try: stanza inesperada lança aqui e, sem ack, o servidor reentregava a cada reconexão
			const {
				fullMessage: msg,
				category,
				author,
				decrypt
			} = decryptMessageNode(node, authState.creds.me!.id, authState.creds.me!.lid || '', signalRepository, logger)

			if (
				msg.message?.protocolMessage?.type === proto.Message.ProtocolMessage.Type.SHARE_PHONE_NUMBER &&
				node.attrs.sender_pn
			) {
				ev.emit('chats.phoneNumberShare', { lid: node.attrs.from, jid: node.attrs.sender_pn })
			}

			if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT) {
				if (
					msg?.messageStubParameters?.[0] === MISSING_KEYS_ERROR_TEXT ||
					msg.messageStubParameters?.[0] === NO_MESSAGE_FOUND_ERROR_TEXT
				) {
					return
				}
			}

			let sendDeliveryReceipt: (() => Promise<void>) | undefined
			await messageMutex.mutex(jidNormalizedUser(msg.key.remoteJid!), jidNormalizedUser(author), async () => {
				await decrypt()
				// message failed to decrypt
				if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT) {
					if (msg?.messageStubParameters?.[0] === MISSING_KEYS_ERROR_TEXT) {
						return ack(NACK_REASONS.ParsingError)
					}

					retryMutex
						.mutex(async () => {
							if (ws.isOpen) {
								if (getBinaryNodeChild(node, 'unavailable')) {
									if (!shouldSkipPlaceholderResend(node)) {
										const pdoKey = buildPlaceholderResendKey(node)
										logger.debug(
											{ id: node.attrs.id, pdoKey },
											'solicitando placeholder resend para mensagem unavailable'
										)
										await requestPlaceholderResend(pdoKey)
									} else {
										logger.debug({ id: node.attrs.id }, 'ignorando placeholder resend para unavailable irrecuperavel')
									}
									return
								}

								await sendRetryRequest(node, true, retryReasonFor(msg.messageStubParameters?.[0]))
								if (retryRequestDelayMs) {
									await delay(retryRequestDelayMs)
								}
							} else {
								logger.debug({ node }, 'connection closed, ignoring retry req')
							}
						})
						.catch(err => logger.warn({ err, id: node.attrs.id }, 'falha ao pedir retry'))

					// o stub de falha não vai ao consumidor: a mensagem de verdade chega depois do retry
					return
				}

				// no type in the receipt => message delivered
				let type: MessageReceiptType = undefined
				let participant = msg.key.participant
				if (category === 'peer') {
					// special peer message
					type = 'peer_msg'
				} else if (msg.key.fromMe) {
					// message was sent by us from a different device
					type = 'sender'
					// need to specially handle this case
					if (isJidUser(msg.key.remoteJid!)) {
						participant = author
					}
				} else if (!sendActiveReceipts) {
					type = 'inactive'
				}

				const isAnyHistoryMsg = getHistoryMsg(msg.message!)
				sendDeliveryReceipt = async () => {
					await sendReceipt(msg.key.remoteJid!, participant!, [msg.key.id!], type)
					// send ack for history message
					if (isAnyHistoryMsg) {
						await sendReceipt(jidNormalizedUser(msg.key.remoteJid!), undefined, [msg.key.id!], 'hist_sync')
					}
				}

				cleanMessage(msg, authState.creds.me!.id)

				await upsertMessage(msg, node.attrs.offline ? 'append' : 'notify')
			})

			// recibo e ack depois do upsert e fora do mutex: rede não segura a decifração das próximas
			if (sendDeliveryReceipt) {
				await sendDeliveryReceipt().catch(err => logger.warn({ err, id: node.attrs.id }, 'falha ao enviar recibo'))
			}
		} catch (error) {
			logger.error({ err: error, node }, 'error in handling message')
		} finally {
			await ack()
		}
	}

	const fetchMessageHistory = async (
		count: number,
		oldestMsgKey: WAMessageKey,
		oldestMsgTimestamp: number | Long
	): Promise<string> => {
		if (!authState.creds.me?.id) {
			throw new Boom('Not authenticated')
		}

		const pdoMessage: proto.Message.IPeerDataOperationRequestMessage = {
			historySyncOnDemandRequest: {
				chatJid: oldestMsgKey.remoteJid,
				oldestMsgFromMe: oldestMsgKey.fromMe,
				oldestMsgId: oldestMsgKey.id,
				oldestMsgTimestampMs: oldestMsgTimestamp,
				onDemandMsgCount: count
			},
			peerDataOperationRequestType: proto.Message.PeerDataOperationRequestType.HISTORY_SYNC_ON_DEMAND
		}

		return sendPeerDataOperationMessage(pdoMessage)
	}

	const handleCall = async (node: BinaryNode) => {
		let status
		const { attrs } = node
		const [infoChild] = getAllBinaryNodeChildren(node)
		const callId = infoChild.attrs['call-id']
		const from = infoChild.attrs.from || infoChild.attrs['call-creator']
		status = getCallStatusFromNode(infoChild)
		if (isLidUser(from) && infoChild.tag === 'relaylatency') {
			const verify = callOfferCache.get(callId)
			if (!verify) {
				status = 'offer'
				callOfferCache.set(callId, true)
			}
		}
		const call: WACallEvent = {
			chatId: attrs.from,
			from,
			id: callId,
			date: new Date(+attrs.t * 1000),
			offline: !!attrs.offline,
			status
		}

		if (status === 'offer') {
			call.isVideo = !!getBinaryNodeChild(infoChild, 'video')
			call.isGroup = infoChild.attrs.type === 'group' || !!infoChild.attrs['group-jid']
			call.groupJid = infoChild.attrs['group-jid']
			callOfferCache.set(call.id, call)
		}

		const existingCall = callOfferCache.get<WACallEvent>(call.id)

		// use existing call info to populate this event
		if (existingCall) {
			call.isVideo = existingCall.isVideo
			call.isGroup = existingCall.isGroup
		}

		// delete data once call has ended
		if (status === 'reject' || status === 'accept' || status === 'timeout' || status === 'terminate') {
			callOfferCache.del(call.id)
			if (isLidUser(from)) {
				callOfferCache.del(from)
			}
		}

		ev.emit('call', [call])

		await sendMessageAck(node)
	}

	const handleBadAck = async ({ attrs }: BinaryNode) => {
		if (pocRelayTrace) {
			logger.info(
				{
					id: attrs.id,
					from: attrs.from,
					to: attrs.to,
					participant: attrs.participant,
					error: attrs.error,
					phash: attrs.phash
				},
				'[POC relay trace] inbound ack'
			)
		}
		if (!attrs.from || !attrs.id) {
			logger.warn({ attrs }, 'ignoring bad ack with missing id/from')
			return
		}

		const key: WAMessageKey = { remoteJid: attrs.from, fromMe: true, id: attrs.id }

		// WARNING: REFRAIN FROM ENABLING THIS FOR NOW. IT WILL CAUSE A LOOP
		// // current hypothesis is that if pash is sent in the ack
		// // it means -- the message hasn't reached all devices yet
		// // we'll retry sending the message here
		// if(attrs.phash) {
		// 	logger.info({ attrs }, 'received phash in ack, resending message...')
		// 	const msg = await getMessage(key)
		// 	if(msg) {
		// 		await relayMessage(key.remoteJid!, msg, { messageId: key.id!, useUserDevicesCache: false })
		// 	} else {
		// 		logger.warn({ attrs }, 'could not send message again, as it was not found')
		// 	}
		// }

		// error in acknowledgement,
		// device could not display the message
		if (attrs.error) {
			if (attrs.error === SERVER_ERROR_CODES.MissingTcToken) {
				// Não reenviar: cada retry sem token conta como um novo reach-out e piora a restrição.
				logger.warn(
					{
						event: 'message_ack_error',
						errorCode: SERVER_ERROR_CODES.MissingTcToken,
						msgId: attrs.id,
						from: attrs.from,
						reachoutTimelocked: true
					},
					'erro 463: conta restrita ou contato sem tctoken'
				)
			} else {
				logger.warn({ attrs }, 'received error in ack')
			}

			if (attrs.error === SERVER_ERROR_CODES.StaleGroupAddressingMode && isJidGroup(attrs.from)) {
				recoverStaleAddressing(attrs.from, attrs.id).catch(err =>
					logger.warn({ err: err?.message, jid: attrs.from, id: attrs.id }, 'falha ao recuperar ack 421')
				)
			}

			ev.emit('messages.update', [
				{
					key,
					update: {
						status: WAMessageStatus.ERROR,
						messageStubParameters: [attrs.error]
					}
				}
			])
		}
	}

	/// processes a node with the given function
	/// and adds the task to the existing buffer if we're buffering events
	const processNodeWithBuffer = async <T>(
		node: BinaryNode,
		identifier: string,
		exec: (node: BinaryNode, offline: boolean) => Promise<T>
	) => {
		ev.buffer()
		await execTask()
		ev.flush()

		function execTask() {
			return exec(node, false).catch(err => onUnexpectedError(err, identifier))
		}
	}

	type MessageType = 'message' | 'call' | 'receipt' | 'notification'

	type OfflineNode = {
		type: MessageType
		node: BinaryNode
	}

	const makeOfflineNodeProcessor = () => {
		const nodeProcessorMap: Map<MessageType, (node: BinaryNode) => Promise<void>> = new Map([
			['message', handleMessage],
			['call', handleCall],
			['receipt', handleReceipt],
			['notification', handleNotification]
		])
		const nodes: OfflineNode[] = []
		// índice de cabeça: shift() é O(n) e backlog de dezenas de milhares de nós virava CPU quadrática
		let head = 0
		let isProcessing = false
		const BATCH_SIZE = 10

		const yieldToEventLoop = () => new Promise<void>(resolve => setImmediate(resolve))

		const enqueue = (type: MessageType, node: BinaryNode) => {
			nodes.push({ type, node })

			if (isProcessing) {
				return
			}

			isProcessing = true

			let current: BinaryNode | undefined
			const promise = async () => {
				let processedInBatch = 0
				while (head < nodes.length && ws.isOpen) {
					const { type, node } = nodes[head]
					nodes[head] = undefined as unknown as OfflineNode
					head += 1
					current = node

					const nodeProcessor = nodeProcessorMap.get(type)

					if (!nodeProcessor) {
						onUnexpectedError(new Error(`unknown offline node type: ${type}`), 'processing offline node')
						continue
					}

					// isolate per-node failures so one bad stanza doesn't stop the queue
					await nodeProcessor(node).catch(err => onUnexpectedError(err, `processing offline ${type}`))

					processedInBatch++
					if (processedInBatch >= BATCH_SIZE) {
						processedInBatch = 0
						// yield so pings/timers/other I/O can run between batches
						await yieldToEventLoop()
					}

					if (head > 1000 && head * 2 > nodes.length) {
						nodes.splice(0, head)
						head = 0
					}
				}

				nodes.length = 0
				head = 0
				isProcessing = false
			}

			promise().catch(error => {
				onUnexpectedError(error, 'processing offline nodes')
				nodes.length = 0
				head = 0
				isProcessing = false
				if (current) {
					sendMessageAck(current).catch(err => logger.warn({ err }, 'falha ao ackar nó offline'))
				}
			})
		}

		const isBusy = () => isProcessing
		return { enqueue, isBusy }
	}

	const offlineNodeProcessor = makeOfflineNodeProcessor()

	const processNode = (
		type: MessageType,
		node: BinaryNode,
		identifier: string,
		exec: (node: BinaryNode) => Promise<void>
	) => {
		const isOffline = !!node.attrs.offline

		// com backlog na fila, o nó ao vivo entra atrás dele: um skmsg ao vivo decifrado antes do SKDM
		// que ainda está no backlog falhava e virava retry
		if (isOffline || offlineNodeProcessor.isBusy()) {
			offlineNodeProcessor.enqueue(type, node)
		} else {
			processNodeWithBuffer(node, identifier, exec)
		}
	}

	// Handles newsletter notifications
	async function handleNewsletterNotification(node: BinaryNode) {
		const from = node.attrs.from
		const [child] = getAllBinaryNodeChildren(node)
		const author = node.attrs.participant

		logger.info({ from, child }, 'got newsletter notification')

		switch (child.tag) {
			case 'reaction':
				const reactionUpdate = {
					id: from,
					server_id: child.attrs.message_id,
					reaction: {
						code: getBinaryNodeChildString(child, 'reaction'),
						count: 1
					}
				}
				ev.emit('newsletter.reaction', reactionUpdate)
				break

			case 'view':
				const viewUpdate = {
					id: from,
					server_id: child.attrs.message_id,
					count: parseInt(child.content?.toString() || '0', 10)
				}
				ev.emit('newsletter.view', viewUpdate)
				break

			case 'participant':
				const participantUpdate = {
					id: from,
					author,
					user: child.attrs.jid,
					action: child.attrs.action,
					new_role: child.attrs.role
				}
				ev.emit('newsletter-participants.update', participantUpdate)
				break

			case 'update':
				const settingsNode = getBinaryNodeChild(child, 'settings')
				if (settingsNode) {
					const update: Record<string, any> = {}
					const nameNode = getBinaryNodeChild(settingsNode, 'name')
					if (nameNode?.content) update.name = nameNode.content.toString()

					const descriptionNode = getBinaryNodeChild(settingsNode, 'description')
					if (descriptionNode?.content) update.description = descriptionNode.content.toString()

					ev.emit('newsletter-settings.update', {
						id: from,
						update
					})
				}

				break

			case 'message':
				const plaintextNode = getBinaryNodeChild(child, 'plaintext')
				if (plaintextNode?.content) {
					try {
						const contentBuf =
							typeof plaintextNode.content === 'string'
								? Buffer.from(plaintextNode.content, 'binary')
								: Buffer.from(plaintextNode.content as Uint8Array)
						const messageProto = proto.Message.decode(contentBuf)
						const fullMessage = proto.WebMessageInfo.fromObject({
							key: {
								remoteJid: from,
								id: child.attrs.message_id || child.attrs.server_id,
								fromMe: false
							},
							message: messageProto,
							messageTimestamp: +child.attrs.t
						})
						await upsertMessage(fullMessage, 'append')
						logger.info('Processed plaintext newsletter message')
					} catch (error) {
						logger.error({ error }, 'Failed to decode plaintext newsletter message')
					}
				}

				break

			default:
				logger.warn({ node }, 'Unknown newsletter notification')
				break
		}
	}

	// Handles mex newsletter notifications
	async function handleMexNewsletterNotification(node: BinaryNode) {
		const mexNode = getBinaryNodeChild(node, 'mex')
		if (!mexNode?.content) {
			logger.warn({ node }, 'Invalid mex newsletter notification')
			return
		}

		let data: any
		try {
			data = JSON.parse(mexNode.content.toString())
		} catch (error) {
			logger.error({ err: error, node }, 'Failed to parse mex newsletter notification')
			return
		}

		const operation = data?.operation
		const updates = data?.updates

		if (!updates || !operation) {
			logger.warn({ data }, 'Invalid mex newsletter notification content')
			return
		}

		logger.info({ operation, updates }, 'got mex newsletter notification')

		switch (operation) {
			case 'NotificationNewsletterUpdate':
				for (const update of updates) {
					if (update.jid && update.settings && Object.keys(update.settings).length > 0) {
						ev.emit('newsletter-settings.update', {
							id: update.jid,
							update: update.settings
						})
					}
				}

				break

			case 'NotificationNewsletterAdminPromote':
				for (const update of updates) {
					if (update.jid && update.user) {
						ev.emit('newsletter-participants.update', {
							id: update.jid,
							author: node.attrs.from,
							user: update.user,
							new_role: 'ADMIN',
							action: 'promote'
						})
					}
				}

				break

			default:
				logger.info({ operation, data }, 'Unhandled mex newsletter notification')
				break
		}
	}
	const handlePresenceUpdate = ({ tag, attrs, content }: BinaryNode) => {
		let presence: PresenceData | undefined
		const jid = attrs.from
		const participant = attrs.participant || attrs.from

		if (shouldIgnoreJid(jid)) {
			return
		}

		if (tag === 'presence') {
			presence = {
				lastKnownPresence: attrs.type === 'unavailable' ? 'unavailable' : 'available',
				lastSeen: attrs.last && attrs.last !== 'deny' ? +attrs.last : undefined
			}
		} else if (Array.isArray(content)) {
			const [firstChild] = content
			let type = firstChild.tag as WAPresence
			if (type === 'paused') {
				type = 'available'
			}

			if (firstChild.attrs?.media === 'audio') {
				type = 'recording'
			}

			presence = { lastKnownPresence: type }
		} else {
			logger.error({ tag, attrs, content }, 'recv invalid presence node')
		}

		if (presence) {
			ev.emit('presence.update', { id: jid, presences: { [participant]: presence } })
		}
	}

	// recv a message
	ws.on('CB:message', (node: BinaryNode) => {
		processNode('message', node, 'processing message', handleMessage)
	})

	ws.on('CB:call', async (node: BinaryNode) => {
		processNode('call', node, 'handling call', handleCall)
	})

	ws.on('CB:receipt', node => {
		processNode('receipt', node, 'handling receipt', handleReceipt)
	})

	ws.on('CB:notification', async (node: BinaryNode) => {
		processNode('notification', node, 'handling notification', handleNotification)
	})
	ws.on('CB:ack,class:message', (node: BinaryNode) => {
		handleBadAck(node).catch(error => onUnexpectedError(error, 'handling bad ack'))
	})
	// <status> de topo (story de contato, rollout desde 2026-09): sem ack o servidor derruba a stream em ~50 min
	// com Stream Errored (ack). Ack simples: NACK deixa o stanza pendente (WhiskeySockets/Baileys#2858)
	ws.on('CB:status', (node: BinaryNode) => {
		sendMessageAck(node).catch(error => onUnexpectedError(error, 'acking status stanza'))
	})
	ws.on('CB:presence', handlePresenceUpdate)
	ws.on('CB:chatstate', handlePresenceUpdate)

	ev.on('call', ([call]) => {
		// missed call + group call notification message generation
		if (call.status === 'timeout' || (call.status === 'offer' && call.isGroup)) {
			const msg: proto.IWebMessageInfo = {
				key: {
					remoteJid: call.chatId,
					id: call.id,
					fromMe: false
				},
				messageTimestamp: unixTimestampSeconds(call.date)
			}
			if (call.status === 'timeout') {
				if (call.isGroup) {
					msg.messageStubType = call.isVideo
						? WAMessageStubType.CALL_MISSED_GROUP_VIDEO
						: WAMessageStubType.CALL_MISSED_GROUP_VOICE
				} else {
					msg.messageStubType = call.isVideo ? WAMessageStubType.CALL_MISSED_VIDEO : WAMessageStubType.CALL_MISSED_VOICE
				}
			} else {
				msg.message = { call: { callKey: Buffer.from(call.id) } }
			}

			const protoMsg = proto.WebMessageInfo.fromObject(msg)
			upsertMessage(protoMsg, call.offline ? 'append' : 'notify')
		}
	})

	ev.on('connection.update', ({ isOnline, connection }) => {
		if (typeof isOnline !== 'undefined') {
			sendActiveReceipts = isOnline
			logger.trace(`sendActiveReceipts set to "${sendActiveReceipts}"`)
		}

		if (connection === 'close') {
			cancelTcTokenPrune()
			void flushTcTokenIndex().catch(err =>
				logger.warn({ err: (err as Error)?.message }, 'falha ao salvar índice de tctokens no close')
			)
		}

		if (isOnline) scheduleTcTokenPrune()
	})

	return {
		...sock,
		sendMessageAck,
		sendRetryRequest,
		rejectCall,
		fetchMessageHistory,
		requestPlaceholderResend
	}
}
