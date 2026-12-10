// Camada de compatibilidade só para o harness: o baileys-voip importa de 'baileys' símbolos da 7.2
// que o fork (6.7.18) não tem. O plano docs/plan-voip-wsocket.md move isto para dentro do src/.
import fork from '../../../lib/index.js'

export * from '../../../lib/index.js'
export default fork.default

const { jidDecode, jidEncode, jidNormalizedUser, resolveTcTokenStorageJid, isTcTokenExpired } = fork

export const isPnUser = jid => !!jid?.endsWith('@s.whatsapp.net')
export const isHostedPnUser = jid => !!jid?.endsWith('@hosted')
export const isHostedLidUser = jid => !!jid?.endsWith('@hosted.lid')

export const transferDevice = (fromJid, toJid) => {
	const device = jidDecode(fromJid)?.device || 0
	const { user, server } = jidDecode(toJid)
	return jidEncode(user, server, device)
}

export const assertMeId = creds => {
	const id = creds.me?.id
	if (!id) throw new Error('socket ainda não autenticado (creds.me.id ausente)')
	return id
}

export async function readTcToken(sock, jid) {
	try {
		const storageJid = resolveTcTokenStorageJid(jidNormalizedUser(jid), sock.getLidForPn)
		const { [storageJid]: entry } = await sock.authState.keys.get('tctoken', [storageJid])
		if (entry?.token?.length && !isTcTokenExpired(entry.timestamp)) return entry.token
	} catch (err) {
		sock.logger?.debug({ err, jid }, 'voip: falha ao ler tctoken')
	}
}

// shortcut: não emite tctoken. Contato que nunca conversou com o bot pode recusar a oferta; o plano expõe o maybeIssueTcToken do fork.
export async function issueTcTokenIfNeeded() {}

/**
 * Completa o socket do fork com o que o host do baileys-voip lê: getStatus, lidMapping,
 * migrateSession e device jids no getUSyncDevices. Devolve um objeto novo; o socket original não muda.
 */
export function withVoipCompat(sock) {
	let status = 'connecting'
	sock.ev.on('connection.update', ({ connection }) => {
		if (connection) status = connection
	})

	const pnByLid = new Map()
	const remember = (pn, lid) => {
		sock.cacheLidMapping(pn, lid)
		pnByLid.set(jidNormalizedUser(lid), jidNormalizedUser(pn))
	}

	const lidMapping = {
		async getLIDForPN(pn) {
			const user = jidNormalizedUser(pn)
			const cached = sock.getLidForPn(user)
			if (cached) return cached
			const [found] = (await sock.onWhatsApp(user).catch(() => undefined)) ?? []
			if (typeof found?.lid !== 'string') return null
			remember(found.jid || user, found.lid)
			return jidNormalizedUser(found.lid)
		},
		async getPNForLID(lid) {
			return pnByLid.get(jidNormalizedUser(lid)) ?? null
		},
		async storeLIDPNMappings(pairs) {
			for (const { lid, pn } of pairs) remember(pn, lid)
		}
	}

	// mesmo endereço Signal que o migrateSessionIfNeeded do fork usa: `<user>.<device>`
	async function migrateSession(fromJid, toJid) {
		const pn = jidDecode(fromJid)
		const lid = jidDecode(toJid)
		if (!pn?.user || !lid?.user) return
		const device = pn.device || 0
		const lidAddr = `${lid.user}.${device}`
		const pnAddr = `${pn.user}.${device}`
		const keys = sock.authState.keys
		const { [lidAddr]: lidSess } = await keys.get('session', [lidAddr])
		if (lidSess) return
		const { [pnAddr]: pnSess } = await keys.get('session', [pnAddr])
		if (pnSess) await keys.set({ session: { [lidAddr]: pnSess } })
	}

	// o fork devolve `jid` = jid do usuário consultado; o host espera o jid do device
	const getUSyncDevices = async (jids, useCache, ignoreZeroDevices) =>
		(await sock.getUSyncDevices(jids, useCache, ignoreZeroDevices)).map(d => ({
			...d,
			jid: jidEncode(d.user, jidDecode(d.jid)?.server ?? 's.whatsapp.net', d.device)
		}))

	return {
		...sock,
		getStatus: () => status,
		getUSyncDevices,
		signalRepository: { ...sock.signalRepository, lidMapping, migrateSession }
	}
}
