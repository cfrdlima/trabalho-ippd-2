package br.ufpel.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;

/** Q4: soma de bytes por recurso. Map emite (recurso, bytes); reduce soma. */
public class Q4BytesPorRecurso {

    public static class Map extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text recurso = new Text();
        private final LongWritable bytes = new LongWritable();
        private final LogParser parser = new LogParser();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            if (parser.parse(linha.toString())) {
                recurso.set(parser.get(LogParser.RECURSO));
                bytes.set(parser.getBytes());
                ctx.write(recurso, bytes);
            }
        }
    }

    public static Job criar(Configuration conf, String entrada, String saida) throws Exception {
        return Jobs.agregacao(conf, "Q4 bytes por recurso", Q4BytesPorRecurso.class, Map.class, entrada, saida);
    }
}
