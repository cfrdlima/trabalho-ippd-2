package br.ufpel.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;

/** Q1: quantidade total de acessos. Map emite ("total", 1); reduce soma. */
public class Q1TotalAcessos {

    public static class Map extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final Text CHAVE = new Text("total");
        private static final LongWritable UM = new LongWritable(1);
        private final LogParser parser = new LogParser();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            if (parser.parse(linha.toString())) {
                ctx.write(CHAVE, UM);
            }
        }
    }

    public static Job criar(Configuration conf, String entrada, String saida) throws Exception {
        Job job = Jobs.agregacao(conf, "Q1 total de acessos", Q1TotalAcessos.class, Map.class, entrada, saida);
        job.setNumReduceTasks(1);
        return job;
    }
}
