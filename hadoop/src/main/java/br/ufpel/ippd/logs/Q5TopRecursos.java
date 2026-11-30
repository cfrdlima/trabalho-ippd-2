package br.ufpel.ippd.logs;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Q5: dez recursos mais acessados (contagem decrescente, empate por nome crescente).
 *
 * Job 1: conta acessos por recurso (map (recurso, 1), combinador e redutor somam).
 * Job 2: cada mapper mantém seu top-10 local e o emite em cleanup(); um único
 * redutor junta os candidatos e produz o top-10 global.
 */
public class Q5TopRecursos {

    static final int N = 10;

    public static class ContaMap extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable UM = new LongWritable(1);
        private final Text recurso = new Text();
        private final LogParser parser = new LogParser();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            if (parser.parse(linha.toString())) {
                recurso.set(parser.get(LogParser.RECURSO));
                ctx.write(recurso, UM);
            }
        }
    }

    /** Par (recurso, contagem) com a ordem pedida no enunciado. */
    static final class Item implements Comparable<Item> {
        final String recurso;
        final long contagem;

        Item(String recurso, long contagem) {
            this.recurso = recurso;
            this.contagem = contagem;
        }

        @Override
        public int compareTo(Item o) {
            int c = Long.compare(o.contagem, contagem);
            return c != 0 ? c : recurso.compareTo(o.recurso);
        }
    }

    /** Mantém os N melhores itens em ordem. */
    static final class TopN {
        private final List<Item> itens = new ArrayList<>();

        void add(Item item) {
            int pos = 0;
            while (pos < itens.size() && itens.get(pos).compareTo(item) <= 0) {
                pos++;
            }
            if (pos < N) {
                itens.add(pos, item);
                if (itens.size() > N) {
                    itens.remove(itens.size() - 1);
                }
            }
        }

        List<Item> itens() {
            return itens;
        }
    }

    /** Lê a saída do job 1 ("recurso\tcontagem") e emite o top-N local. */
    public static class TopMap extends Mapper<LongWritable, Text, NullWritable, Text> {
        private final TopN top = new TopN();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx) {
            String s = linha.toString();
            int tab = s.lastIndexOf('\t');
            if (tab > 0) {
                top.add(new Item(s.substring(0, tab), Long.parseLong(s.substring(tab + 1).trim())));
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Item i : top.itens()) {
                ctx.write(NullWritable.get(), new Text(i.recurso + "\t" + i.contagem));
            }
        }
    }

    public static class TopReduce extends Reducer<NullWritable, Text, Text, LongWritable> {
        @Override
        protected void reduce(NullWritable k, Iterable<Text> valores, Context ctx)
                throws IOException, InterruptedException {
            TopN top = new TopN();
            for (Text v : valores) {
                String s = v.toString();
                int tab = s.lastIndexOf('\t');
                top.add(new Item(s.substring(0, tab), Long.parseLong(s.substring(tab + 1))));
            }
            for (Item i : top.itens()) {
                ctx.write(new Text(i.recurso), new LongWritable(i.contagem));
            }
        }
    }

    public static boolean executar(Configuration conf, String entrada, String saida) throws Exception {
        String intermediario = saida + "_contagens";
        Job conta = Jobs.agregacao(conf, "Q5 contagem por recurso", Q5TopRecursos.class,
                ContaMap.class, entrada, intermediario);
        if (!conta.waitForCompletion(true)) {
            return false;
        }

        Job top = Job.getInstance(conf, "Q5 top-10 recursos");
        top.setJarByClass(Q5TopRecursos.class);
        top.setMapperClass(TopMap.class);
        top.setReducerClass(TopReduce.class);
        top.setNumReduceTasks(1);
        top.setMapOutputKeyClass(NullWritable.class);
        top.setMapOutputValueClass(Text.class);
        top.setOutputKeyClass(Text.class);
        top.setOutputValueClass(LongWritable.class);
        FileInputFormat.addInputPath(top, new Path(intermediario));
        Path out = new Path(saida);
        FileSystem fs = out.getFileSystem(conf);
        if (fs.exists(out)) {
            fs.delete(out, true);
        }
        FileOutputFormat.setOutputPath(top, out);
        boolean ok = top.waitForCompletion(true);
        fs.delete(new Path(intermediario), true);
        return ok;
    }
}
