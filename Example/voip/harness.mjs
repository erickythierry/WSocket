// Harness de VoIP no fork: liga (ou atende) e toca um arquivo de áudio na chamada.
//
//   npm i
//   npm run smoke                                   # sem WhatsApp: WASM, FFmpeg e node-datachannel
//   AUDIO=./hello.mp3 TARGET=5511999999999 npm start # o bot liga para TARGET e toca o arquivo
//   AUDIO=./hello.mp3 npm start                      # o bot atende quem ligar e toca o arquivo
//   PAIR=5511888888888 npm start                     # vincula por código em vez de QR
//
// AUTH_DIR (padrão ./.auth) guarda a sessão; use um número de teste, não um bot de produção.
import { EventEmitter } from 'node:events'
import { existsSync } from 'node:fs'
import pino from 'pino'
import qrcode from 'qrcode-terminal'
import makeWASocket, { Browsers, DisconnectReason, useMultiFileAuthState, withVoipCompat } from 'baileys'
import {
	CallStatus,
	createAudioPlayer,
	createAudioResource,
	createCallManager,
	createVideoPlayer,
	createVideoResource,
	entersState
} from 'baileys-voip'

// VIDEO=arquivo.mp4 transmite imagem e som do arquivo; AUDIO fica ignorado
// MIRROR=1 devolve a câmera de quem ligou, sem áudio; VIDEO e AUDIO ficam ignorados
const MIRROR = !!process.env.MIRROR
const VIDEO = MIRROR ? undefined : process.env.VIDEO
const AUDIO = VIDEO ?? process.env.AUDIO ?? './hello.mp3'
const [VIDEO_W, VIDEO_H] = (process.env.VIDEO_SIZE ?? '360x640').split('x').map(Number)
const VIDEO_FPS = Number(process.env.VIDEO_FPS ?? 15)
const TARGET = process.env.TARGET?.replace(/\D/g, '')
const AUTH_DIR = process.env.AUTH_DIR ?? './.auth'
const log = pino({ level: process.env.LOG_LEVEL ?? 'debug' }, pino.destination('./voip.log'))

if (process.env.SMOKE) await smoke()
else if (!existsSync(AUDIO)) console.error(`arquivo de áudio não encontrado: ${AUDIO}`), process.exit(1)
else await start()

async function smoke() {
	const fake = {
		ev: new EventEmitter(),
		ws: new EventEmitter(),
		authState: { creds: {} },
		signalRepository: { lidMapping: {} },
		logger: log,
		onUnexpectedError: e => console.error(e)
	}
	const calls = createCallManager(fake)
	await calls.ready
	console.log('ok: engine WASM carregado')
	await import('node-datachannel')
	console.log('ok: node-datachannel carregado')
	if (existsSync(AUDIO)) {
		const resource = createAudioResource(AUDIO)
		let bytes = 0
		for await (const chunk of resource.stream) bytes += chunk.length
		console.log(`ok: FFmpeg decodificou ${AUDIO} em ${(bytes / 32000).toFixed(1)}s de PCM 16 kHz`)
	} else {
		console.log(`aviso: ${AUDIO} não existe, FFmpeg não foi testado`)
	}
	await calls.destroy()
	process.exit(0)
}

async function start() {
	const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR)
	const raw = makeWASocket({ auth: state, logger: log, browser: Browsers.ubuntu('Chrome'), printQRInTerminal: false })
	raw.ev.on('creds.update', saveCreds)
	const sock = withVoipCompat(raw)
	const calls = createCallManager(sock)
	let placed = false

	calls.on('error', err => console.error('erro no gerenciador de chamadas:', err))
	calls.on('missed', (id, reason) => console.log(`chamada ${id} perdida (${reason})`))
	calls.on('incoming', offer => {
		const tipo = offer.isVideo ? 'vídeo' : 'voz'
		console.log(`📞 chamada de ${tipo} de ${offer.callerPn ?? offer.caller} (${offer.name ?? 'sem nome'}), atendendo`)
		offer
			.accept({ video: (MIRROR || !!VIDEO) && offer.isVideo, fps: VIDEO_FPS })
			.then(MIRROR ? mirror : play)
			.catch(err => console.error('falha ao atender:', err))
	})

	raw.ev.on('connection.update', async ({ connection, lastDisconnect, qr }) => {
		if (qr && !process.env.PAIR) qrcode.generate(qr, { small: true })
		if (connection === 'open') {
			console.log(`conectado como ${raw.authState.creds.me?.id}`)
			if (TARGET && !placed) {
				placed = true
				console.log(`ligando para ${TARGET}...`)
				calls
					.place(`${TARGET}@s.whatsapp.net`, { video: MIRROR || !!VIDEO, fps: VIDEO_FPS })
					.then(MIRROR ? mirror : play)
					.catch(err => console.error('falha ao ligar:', err))
			} else if (!TARGET) {
				console.log('esperando ligação...')
			}
		}
		if (connection === 'close') {
			const code = lastDisconnect?.error?.output?.statusCode
			console.log(`conexão fechada (${code}). ${code === DisconnectReason.restartRequired ? 'Rode de novo para concluir o vínculo.' : ''}`)
			process.exit(code === DisconnectReason.loggedOut ? 1 : 0)
		}
	})

	if (process.env.PAIR && !state.creds.registered) {
		await raw.waitForConnectionUpdate(u => !!u.qr)
		console.log(`código de pareamento: ${await raw.requestPairingCode(process.env.PAIR.replace(/\D/g, ''))}`)
	}
}

async function play(call) {
	const player = createAudioPlayer()
	const video = VIDEO ? createVideoPlayer() : undefined
	call.on('stateChange', (from, to) => console.log(`chamada ${call.id}: ${from.status} -> ${to.status}`))
	call.on('peerVideo', (state, jid) => console.log(`vídeo de ${jid}: ${state}`))
	call.on('videoUpgradeRequest', () => {
		console.log('pedido para virar chamada de vídeo, aceitando')
		call.acceptVideo({ fps: VIDEO_FPS }).catch(err => console.error('falha ao aceitar vídeo:', err.message))
	})
	video?.on('stateChange', (from, to) => console.log(`vídeo: ${from.status} -> ${to.status}`))
	video?.on('error', err => console.error('erro no vídeo:', err.message))
	call.on('debug', event => log.debug({ event }, 'voip engine'))
	call.on('error', err => console.error('erro de mídia:', err.message))
	call.once(CallStatus.Ended, (_, { endReason }) => {
		player.stop()
		video?.stop()
		console.log('chamada encerrada:', endReason)
	})
	player.on('stateChange', (from, to) => console.log(`player: ${from.status} -> ${to.status}`))
	player.on('error', err => console.error('erro no player:', err.message))
	player.once('idle', () => {
		console.log('áudio terminou, desligando em 2s')
		setTimeout(() => call.hangup().catch(() => {}), 2000)
	})

	try {
		await entersState(call, CallStatus.Active, 45_000)
	} catch (err) {
		console.error('a chamada não ficou ativa em 45s:', err.message)
		await call.hangup().catch(() => {})
		return
	}
	call.subscribe(player)
	player.play(createAudioResource(AUDIO))
	if (!video) return
	call.subscribe(video)
	video.play(createVideoResource(VIDEO, { width: VIDEO_W, height: VIDEO_H, fps: VIDEO_FPS }))
	// chamada de voz: pede ao outro lado para virar vídeo
	if (!call.videoEnabled) {
		console.log('chamada de voz, pedindo vídeo')
		await call.startVideo({ fps: VIDEO_FPS }).catch(err => console.error('falha ao iniciar vídeo:', err.message))
	}
}

// Espelho: a câmera de quem está na chamada volta para a pessoa, reencodada em Baseline pelo FFmpeg
async function mirror(call) {
	const video = createVideoPlayer()
	call.on('stateChange', (from, to) => console.log(`chamada ${call.id}: ${from.status} -> ${to.status}`))
	call.on('peerVideo', (state, jid) => console.log(`vídeo de ${jid}: ${state}`))
	call.on('videoUpgradeRequest', () => {
		console.log('pedido para virar chamada de vídeo, aceitando')
		call.acceptVideo({ fps: VIDEO_FPS }).catch(err => console.error('falha ao aceitar vídeo:', err.message))
	})
	call.on('debug', event => log.debug({ event }, 'voip engine'))
	call.on('error', err => console.error('erro de mídia:', err.message))
	video.on('stateChange', (from, to) => console.log(`espelho: ${from.status} -> ${to.status}`))
	video.on('error', err => console.error('erro no espelho:', err.message))
	call.once(CallStatus.Ended, (_, { endReason }) => {
		video.stop()
		console.log('chamada encerrada:', endReason)
	})

	try {
		await entersState(call, CallStatus.Active, 45_000)
	} catch (err) {
		console.error('a chamada não ficou ativa em 45s:', err.message)
		await call.hangup().catch(() => {})
		return
	}

	// a imagem chega com a rotação da câmera da pessoa; devolve com a mesma rotação
	let turns = -1
	call.videoReceiver.on('frame', frame => {
		const next = (frame.orientation / 90) & 3
		if (next === turns) return
		turns = next
		call.setVideoOrientation(next).catch(() => {})
	})

	const camera = call.receiver.video(call.peer)
	call.subscribe(video)
	video.play(
		createVideoResource(camera, {
			width: VIDEO_W,
			height: VIDEO_H,
			fps: VIDEO_FPS,
			// probesize menor corta ~0,7 s do início; nobuffer trava o FFmpeg com entrada por pipe
			inputArgs: ['-f', 'h264', '-framerate', String(VIDEO_FPS), '-probesize', '32768', '-analyzeduration', '0']
		})
	)
	if (!call.videoEnabled) {
		console.log('chamada de voz, pedindo vídeo')
		await call.startVideo({ fps: VIDEO_FPS }).catch(err => console.error('falha ao iniciar vídeo:', err.message))
	}
}
