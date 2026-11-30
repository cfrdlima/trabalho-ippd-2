package br.ufpel.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;

/** Q3: acessos por status HTTP. Map emite (status, 1); reduce soma. */
public class Q3AcessosPorStatus {

    public static class Map extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable UM = new LongWritable(1);
        private final Text status = new Text();
        private final LogParser parser = new LogParser();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            if (parser.parse(linha.toString())) {
                status.set(parser.get(LogParser.STATUS));
                ctx.write(status, UM);
            }
        }
    }

    public static Job criar(Configuration conf, String entrada, String saida) throws Exception {
        return Jobs.agregacao(conf, "Q3 acessos por status", Q3AcessosPorStatus.class, Map.class, entrada, saida);
    }
}
