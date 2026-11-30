package br.ufpel.ippd.logs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Ponto de entrada: hadoop jar logs-mapreduce.jar [-D prop=valor ...] <q1..q5> <entrada> <saida>
 *
 * Opções -D úteis para os experimentos:
 *   mapreduce.job.reduces=N                              número de redutores
 *   mapreduce.input.fileinputformat.split.maxsize=BYTES  tamanho máximo do split (controla nº de mappers)
 */
public class Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Uso: hadoop jar logs-mapreduce.jar [-D prop=valor] <q1|q2|q3|q4|q5> <entrada> <saida>");
            return 2;
        }
        Configuration conf = getConf();
        String consulta = args[0].toLowerCase();
        String entrada = args[1];
        String saida = args[2];

        long inicio = System.nanoTime();
        boolean ok;
        Job job;
        switch (consulta) {
            case "q1":
                job = Q1TotalAcessos.criar(conf, entrada, saida);
                ok = job.waitForCompletion(true);
                break;
            case "q2":
                job = Q2AcessosPorIp.criar(conf, entrada, saida);
                ok = job.waitForCompletion(true);
                break;
            case "q3":
                job = Q3AcessosPorStatus.criar(conf, entrada, saida);
                ok = job.waitForCompletion(true);
                break;
            case "q4":
                job = Q4BytesPorRecurso.criar(conf, entrada, saida);
                ok = job.waitForCompletion(true);
                break;
            case "q5":
                ok = Q5TopRecursos.executar(conf, entrada, saida);
                break;
            default:
                System.err.println("Consulta desconhecida: " + args[0]);
                return 2;
        }
        double segundos = (System.nanoTime() - inicio) / 1e9;
        System.err.printf("TEMPO_JOB_S=%.3f%n", segundos);
        return ok ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Driver(), args));
    }
}
