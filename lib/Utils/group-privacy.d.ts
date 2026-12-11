export declare const GATE_PRIVACIDADE_ATIVO = false;
/** Com a privacidade avançada ligada o servidor recusa (421) todo envio do dispositivo vinculado ao grupo. */
export declare const bloquearEnvioComPrivacidadeAvancada: (jid: string, groupData: {
    limitSharing?: boolean;
} | undefined, ativo?: boolean) => void;
/**
 * Um refresh de metadata por grupo a cada `intervaloMs`, compartilhado entre a notificação w:gp2 desconhecida e o
 * 421 esgotado. Teto de `maxGrupos` entradas: vencidos saem primeiro; cheio e sem vencidos, sai o mais antigo.
 */
export declare const makeGroupRefreshThrottle: ({ intervaloMs, maxGrupos }: {
    intervaloMs: number;
    maxGrupos: number;
}) => (jid: string, agora?: number) => boolean;
