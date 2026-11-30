package br.ufpel.ippd.logs;

/**
 * Interpreta uma linha do CSV de logs: timestamp,ip,recurso,status,bytes.
 * O cabeçalho e linhas malformadas são descartados (parse retorna false).
 */
public final class LogParser {

    public static final int TIMESTAMP = 0;
    public static final int IP = 1;
    public static final int RECURSO = 2;
    public static final int STATUS = 3;
    public static final int BYTES = 4;

    private final String[] campos = new String[5];

    public boolean parse(String linha) {
        if (linha == null || linha.isEmpty() || linha.startsWith("timestamp")) {
            return false;
        }
        int inicio = 0;
        for (int i = 0; i < 4; i++) {
            int virgula = linha.indexOf(',', inicio);
            if (virgula < 0) {
                return false;
            }
            campos[i] = linha.substring(inicio, virgula);
            inicio = virgula + 1;
        }
        if (linha.indexOf(',', inicio) >= 0) {
            return false;
        }
        campos[4] = linha.substring(inicio).trim();
        return true;
    }

    public String get(int campo) {
        return campos[campo];
    }

    public long getBytes() {
        return Long.parseLong(campos[BYTES]);
    }
}
