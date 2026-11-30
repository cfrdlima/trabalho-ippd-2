package br.ufpel.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;

/** Q2: acessos por IP. Map emite (IP, 1); combinador e redutor somam por IP. */
public class Q2AcessosPorIp {

    public static class Map extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable UM = new LongWritable(1);
        private final Text ip = new Text();
        private final LogParser parser = new LogParser();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            if (parser.parse(linha.toString())) {
                ip.set(parser.get(LogParser.IP));
                ctx.write(ip, UM);
            }
        }
    }

    public static Job criar(Configuration conf, String entrada, String saida) throws Exception {
        return Jobs.agregacao(conf, "Q2 acessos por IP", Q2AcessosPorIp.class, Map.class, entrada, saida);
    }
}
