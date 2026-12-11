"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.makeGroupRefreshThrottle = exports.bloquearEnvioComPrivacidadeAvancada = exports.GATE_PRIVACIDADE_ATIVO = void 0;
const boom_1 = require("@hapi/boom");
// desligado em 2026-12-10: o bot decifrou e rodou /ping num grupo marcado, então limitSharing tem falso positivo
exports.GATE_PRIVACIDADE_ATIVO = false;
/** Com a privacidade avançada ligada o servidor recusa (421) todo envio do dispositivo vinculado ao grupo. */
const bloquearEnvioComPrivacidadeAvancada = (jid, groupData, ativo = exports.GATE_PRIVACIDADE_ATIVO) => {
    if (ativo && (groupData === null || groupData === void 0 ? void 0 : groupData.limitSharing) === true) {
        throw new boom_1.Boom('grupo com privacidade avançada: envio bloqueado', {
            statusCode: 403,
            data: { jid, limitSharing: true }
        });
    }
};
exports.bloquearEnvioComPrivacidadeAvancada = bloquearEnvioComPrivacidadeAvancada;
/**
 * Um refresh de metadata por grupo a cada `intervaloMs`, compartilhado entre a notificação w:gp2 desconhecida e o
 * 421 esgotado. Teto de `maxGrupos` entradas: vencidos saem primeiro; cheio e sem vencidos, sai o mais antigo.
 */
const makeGroupRefreshThrottle = ({ intervaloMs, maxGrupos }) => {
    // a ordem de inserção é a ordem do tempo (a chave é reinserida a cada emissão)
    const ultimos = new Map();
    return (jid, agora = Date.now()) => {
        const ultimo = ultimos.get(jid);
        if (ultimo !== undefined && agora - ultimo < intervaloMs) {
            return false;
        }
        ultimos.delete(jid);
        if (ultimos.size >= maxGrupos) {
            for (const [chave, quando] of ultimos) {
                if (agora - quando < intervaloMs) {
                    break;
                }
                ultimos.delete(chave);
            }
            if (ultimos.size >= maxGrupos) {
                ultimos.delete(ultimos.keys().next().value);
            }
        }
        ultimos.set(jid, agora);
        return true;
    };
};
exports.makeGroupRefreshThrottle = makeGroupRefreshThrottle;
