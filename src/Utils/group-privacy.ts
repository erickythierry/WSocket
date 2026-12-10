import { Boom } from '@hapi/boom'

/** Com a privacidade avançada ligada o servidor recusa (421) todo envio do dispositivo vinculado ao grupo. */
export const bloquearEnvioComPrivacidadeAvancada = (jid: string, groupData: { limitSharing?: boolean } | undefined) => {
	if (groupData?.limitSharing === true) {
		throw new Boom('grupo com privacidade avançada: envio bloqueado', {
			statusCode: 403,
			data: { jid, limitSharing: true }
		})
	}
}

/**
 * Um refresh de metadata por grupo a cada `intervaloMs`, compartilhado entre a notificação w:gp2 desconhecida e o
 * 421 esgotado. Teto de `maxGrupos` entradas: vencidos saem primeiro; cheio e sem vencidos, sai o mais antigo.
 */
export const makeGroupRefreshThrottle = ({ intervaloMs, maxGrupos }: { intervaloMs: number; maxGrupos: number }) => {
	// a ordem de inserção é a ordem do tempo (a chave é reinserida a cada emissão)
	const ultimos = new Map<string, number>()
	return (jid: string, agora = Date.now()): boolean => {
		const ultimo = ultimos.get(jid)
		if (ultimo !== undefined && agora - ultimo < intervaloMs) {
			return false
		}

		ultimos.delete(jid)
		if (ultimos.size >= maxGrupos) {
			for (const [chave, quando] of ultimos) {
				if (agora - quando < intervaloMs) {
					break
				}

				ultimos.delete(chave)
			}

			if (ultimos.size >= maxGrupos) {
				ultimos.delete(ultimos.keys().next().value!)
			}
		}

		ultimos.set(jid, agora)
		return true
	}
}
