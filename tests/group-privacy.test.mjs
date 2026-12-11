import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { bloquearEnvioComPrivacidadeAvancada, makeGroupRefreshThrottle } from '../src/Utils/group-privacy.ts'

// o socket real vem do lib/ (o src/ importa WAProto como diretório, que o node não resolve sem build)
const require = createRequire(import.meta.url)
const { default: makeWASocket } = require('../lib/index.js')
const { extractGroupMetadata } = require('../lib/Socket/groups.js')
const { initAuthCreds } = require('../lib/Utils/auth-utils.js')
const pino = require('pino')

const G = '120363412919842815@g.us'
const G2 = '120363317250908000@g.us'
const ME = '5511999999999:1@s.whatsapp.net'

const grupo = filhos => ({
	tag: 'iq',
	attrs: {},
	content: [
		{
			tag: 'group',
			attrs: { id: '120363412919842815', subject: 'ARKHAM', addressing_mode: 'lid' },
			content: filhos.map(tag => ({ tag, attrs: {} }))
		}
	]
})

test('R1: limitSharing é true com qualquer um dos dois filhos e false sem eles', () => {
	const casos = [
		[['limit_sharing_enabled', 'limit_companion_sharing_enabled'], true],
		[['limit_sharing_enabled'], true],
		[['limit_companion_sharing_enabled'], true],
		[['announcement', 'locked'], false],
		[[], false]
	]
	for (const [filhos, esperado] of casos) {
		assert.equal(extractGroupMetadata(grupo(filhos)).limitSharing, esperado, filhos.join(','))
	}
})

test('R2: o gate lança Boom 403 só com limitSharing === true', () => {
	assert.throws(
		() => bloquearEnvioComPrivacidadeAvancada(G, { limitSharing: true }, true),
		err =>
			err.isBoom &&
			err.output.statusCode === 403 &&
			err.message === 'grupo com privacidade avançada: envio bloqueado' &&
			err.data.limitSharing === true &&
			err.data.jid === G
	)
	for (const dado of [{ limitSharing: false }, {}, undefined]) {
		assert.doesNotThrow(() => bloquearEnvioComPrivacidadeAvancada(G, dado, true))
	}
	assert.doesNotThrow(() => bloquearEnvioComPrivacidadeAvancada(G, { limitSharing: true }), 'gate desligado por padrão')
})

test('throttle: 1 por grupo a cada intervalo, grupos independentes, vencido libera', () => {
	const pode = makeGroupRefreshThrottle({ intervaloMs: 30_000, maxGrupos: 10 })
	assert.equal(pode(G, 0), true)
	assert.equal(pode(G, 29_999), false)
	assert.equal(pode(G2, 100), true)
	assert.equal(pode(G, 30_000), true)
})

test('throttle: teto de entradas; vencidos saem antes, cheio de recentes sai o mais antigo', () => {
	const pode = makeGroupRefreshThrottle({ intervaloMs: 30_000, maxGrupos: 2 })
	assert.equal(pode('a@g.us', 0), true)
	assert.equal(pode('b@g.us', 10), true)
	assert.equal(pode('c@g.us', 20), true) // 'a' sai para caber 'c'
	assert.equal(pode('b@g.us', 30), false)
	assert.equal(pode('a@g.us', 40), true) // 'a' foi esquecido; 'b' sai
	assert.equal(pode('b@g.us', 50), true)
	assert.equal(pode('c@g.us', 60_000), true) // vencidos não seguram vaga
})

const abrirSocket = (extra = {}) => {
	const sock = makeWASocket({
		auth: { creds: { ...initAuthCreds(), me: { id: ME } }, keys: { get: async () => ({}), set: async () => {} } },
		waWebSocketUrl: 'ws://127.0.0.1:1',
		logger: pino({ level: 'silent' }),
		...extra
	})
	const updates = []
	sock.ev.process(async eventos => {
		if (eventos['groups.update']) updates.push(...eventos['groups.update'])
		if (eventos['messages.upsert']) updates.push({ upsert: eventos['messages.upsert'] })
	})
	return { sock, updates }
}
const parar = async sock => {
	sock.end(undefined)
	await new Promise(r => setTimeout(r, 20))
}
const dormir = ms => new Promise(r => setTimeout(r, ms))
// espera positiva: poll até 1 s, sem depender da velocidade da máquina
const ate = async condicao => {
	for (let i = 0; i < 100 && !condicao(); i++) await dormir(10)
}
// espera negativa ("não emitiu"): pode no máximo deixar passar um falso verde, nunca falhar por lentidão
const quieto = () => dormir(50)
const notificacao = (grupoJid, tag, attrs = {}) => ({
	tag: 'notification',
	attrs: { type: 'w:gp2', from: grupoJid, participant: '5511888888888@s.whatsapp.net', id: `n-${tag}-${Math.random()}`, t: '1' },
	content: [{ tag, attrs, content: undefined }]
})

test('R3: w:gp2 de tag desconhecida emite groups.update {id} com throttle; tag conhecida segue virando stub', async () => {
	const { sock, updates } = abrirSocket()
	try {
		sock.ws.emit('CB:notification', notificacao(G, 'limit_sharing_enabled'))
		await ate(() => updates.length >= 1)
		assert.deepEqual(updates, [{ id: G }])

		sock.ws.emit('CB:notification', notificacao(G, 'limit_companion_sharing_enabled'))
		await quieto()
		assert.equal(updates.length, 1, 'segunda dentro de 30 s não emite')

		sock.ws.emit('CB:notification', notificacao(G2, 'qualquer_tag_nova'))
		await ate(() => updates.length >= 2)
		assert.deepEqual(updates[1], { id: G2 })
		assert.equal(updates.length, 2)
		assert.ok(!updates.some(u => u.upsert), 'tag desconhecida não gera upsert de mensagem')

		sock.ws.emit('CB:notification', notificacao('120363000000000001@g.us', 'subject', { subject: 'novo nome' }))
		await ate(() => updates.some(u => u.upsert))
		const stub = updates.find(u => u.upsert)
		assert.equal(stub.upsert.messages[0].messageStubParameters[0], 'novo nome')
		assert.equal(
			updates.filter(u => u.id && Object.keys(u).length === 1).length,
			2,
			'subject não pede refresh (o groups.update com subject vem do process-message, como antes)'
		)
	} finally {
		await parar(sock)
	}
})

test.skip('R2 (gate desligado): relayMessage lança o Boom antes de cifrar/enviar, com metadata do cache e da busca direta, para qualquer conteúdo', async () => {
	const mensagens = [
		{ conversation: 'oi' },
		{ protocolMessage: { type: 0, key: { remoteJid: G, fromMe: true, id: 'X' } } },
		{ reactionMessage: { key: { remoteJid: G, fromMe: true, id: 'X' }, text: '👍' } },
		{ protocolMessage: { type: 14, editedMessage: { conversation: 'novo' }, key: { remoteJid: G, fromMe: true, id: 'X' } } }
	]
	const bloqueado = err => err.output?.statusCode === 403 && err.data?.limitSharing === true && err.data.jid === G

	// metadata do cache
	const comCache = abrirSocket({ cachedGroupMetadata: async () => ({ id: G, participants: [], limitSharing: true }) })
	try {
		for (const message of mensagens) {
			await assert.rejects(comCache.sock.relayMessage(G, message, { messageId: 'M1' }), bloqueado)
		}
	} finally {
		await parar(comCache.sock)
	}

	// busca direta (useCachedGroupMetadata:false, como o reenvio de 421 "novo"): o iq w:g2 é respondido pelo ws
	const { WebSocketClient } = require('../lib/Socket/Client/websocket.js')
	const protoSend = WebSocketClient.prototype.send
	const protoConnect = WebSocketClient.prototype.connect
	WebSocketClient.prototype.connect = async () => {}
	const protoIsOpen = Object.getOwnPropertyDescriptor(WebSocketClient.prototype, 'isOpen')
	const enviados = []
	WebSocketClient.prototype.send = function (dados, cb) {
		enviados.push(dados)
		cb?.()
		return true
	}
	Object.defineProperty(WebSocketClient.prototype, 'isOpen', { get: () => true, configurable: true })
	const direto = abrirSocket({ cachedGroupMetadata: async () => assert.fail('não deve consultar o cache') })
	try {
		const on = direto.sock.ws.on.bind(direto.sock.ws)
		direto.sock.ws.on = (evento, fn) => {
			if (typeof evento === 'string' && evento.startsWith('TAG:')) {
				setImmediate(() => fn(grupo(['limit_companion_sharing_enabled'])))
			}

			return on(evento, fn)
		}

		await assert.rejects(
			direto.sock.relayMessage(G, { conversation: 'oi' }, { messageId: 'M2', useCachedGroupMetadata: false }),
			bloqueado
		)
		assert.equal(enviados.length, 1, 'só o iq da metadata saiu; nenhuma mensagem')
	} finally {
		await parar(direto.sock)
		WebSocketClient.prototype.send = protoSend
		WebSocketClient.prototype.connect = protoConnect
		Object.defineProperty(WebSocketClient.prototype, 'isOpen', protoIsOpen)
	}
})

test('R4: ack 421 com janela esgotada emite groups.update {id} com throttle e sem novo relay; ciclo novo e rajada seguem iguais', async () => {
	let consultasAoCache = 0
	const { sock, updates } = abrirSocket({
		getMessage: async () => ({ conversation: 'oi' }),
		cachedGroupMetadata: async () => {
			consultasAoCache++
			return { id: G, participants: [], limitSharing: true }
		}
	})
	let n = 0
	const ack421 = () => ({ tag: 'ack', attrs: { class: 'message', from: G, id: `A${n++}`, error: '421' } })
	try {
		// 1º: ciclo novo (emite, reenvia por busca direta); 2º a 5º: rajada (reenvia pelo cache)
		for (let i = 0; i < 5; i++) {
			sock.ws.emit('CB:ack,class:message', ack421())
			await ate(() => (i === 0 ? updates.length >= 1 : consultasAoCache >= i))
		}

		assert.deepEqual(updates, [{ id: G }], 'só o ciclo novo emitiu')
		assert.equal(consultasAoCache, 4, 'a rajada reenviou 4 vezes')

		// 6º: guarda esgotada -> emite, sem relay
		sock.ws.emit('CB:ack,class:message', ack421())
		await ate(() => updates.length >= 2)
		assert.deepEqual(updates, [{ id: G }, { id: G }])
		assert.equal(consultasAoCache, 4, 'sem novo relay')

		// 7º: dentro dos 30 s do throttle -> não emite de novo
		sock.ws.emit('CB:ack,class:message', ack421())
		await quieto()
		assert.equal(updates.length, 2)
		assert.equal(consultasAoCache, 4)
	} finally {
		await parar(sock)
	}
})

test('R4: 421 de mensagem fora do cache (delete) também pede refresh, uma vez por janela, sem relay', async () => {
	let consultasAoCache = 0
	const { sock, updates } = abrirSocket({
		getMessage: async () => ({ protocolMessage: { type: 0, key: { remoteJid: G, fromMe: true, id: 'X' } } }),
		cachedGroupMetadata: async () => {
			consultasAoCache++
			return { id: G, participants: [] }
		}
	})
	let n = 0
	const ack421 = () => ({ tag: 'ack', attrs: { class: 'message', from: G, id: `D${n++}`, error: '421' } })
	try {
		sock.ws.emit('CB:ack,class:message', ack421())
		await ate(() => updates.length >= 1)
		assert.deepEqual(updates, [{ id: G }])

		sock.ws.emit('CB:ack,class:message', ack421())
		await quieto()
		assert.equal(updates.length, 1, 'segunda dentro de 30 s não emite')
		assert.equal(consultasAoCache, 0, 'sem relay')
	} finally {
		await parar(sock)
	}
})
