package br.ufpel.ippd.logs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Utilitário para montar jobs de agregação (mapper -> soma). */
final class Jobs {

    private Jobs() {
    }

    static Job agregacao(Configuration conf, String nome, Class<?> principal,
                         Class<? extends Mapper<?, ?, Text, LongWritable>> mapper,
                         String entrada, String saida) throws Exception {
        Job job = Job.getInstance(conf, nome);
        job.setJarByClass(principal);
        job.setMapperClass(mapper);
        job.setCombinerClass(SomaReducer.class);
        job.setReducerClass(SomaReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        FileInputFormat.addInputPath(job, new Path(entrada));
        Path out = new Path(saida);
        FileSystem fs = out.getFileSystem(conf);
        if (fs.exists(out)) {
            fs.delete(out, true);
        }
        FileOutputFormat.setOutputPath(job, out);
        return job;
    }
}
