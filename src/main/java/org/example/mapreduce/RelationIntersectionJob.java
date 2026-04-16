package org.example.mapreduce;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

/**
 * MapReduce：求关系 R 与关系 S 的交集（模式均为 name,age,gender）。
 * <p>
 * 思路：Mapper 根据分片所属文件名输出 (完整记录行, R 或 S)；Reducer 对同一记录若同时收到 R 与 S 则输出一行。
 * </p>
 * <p>
 * Hadoop 运行示例（请先将 R.txt、S.txt 上传至 HDFS，文件名需能区分 R / S，如 R.txt 与 S.txt）：
 * {@code hadoop jar hadoop_java-1.0-SNAPSHOT.jar org.example.mapreduce.RelationIntersectionJob /mytestdir/ch04/R.txt /mytestdir/ch04/S.txt /mytestdir/ch04/intersection_out}
 * </p>
 */
public final class RelationIntersectionJob {

    /** 作业计数器分组名（便于 Web UI / 命令行查看统计） */
    private static final String COUNTER_GROUP = "RelationIntersection";

    /** CSV 表头，与资源文件第一行一致，用于跳过 */
    private static final String HEADER_LINE = "name,age,gender";

    /** Map 输出值：标记记录来自关系 R */
    private static final Text TAG_R = new Text("R");
    /** Map 输出值：标记记录来自关系 S */
    private static final Text TAG_S = new Text("S");

    /** 无命令行参数时使用的默认 HDFS 输入 R（与实验目录 /mytestdir/ch04 一致） */
    private static final String DEFAULT_HDFS_R = "/mytestdir/ch04/R.txt";
    /** 无命令行参数时使用的默认 HDFS 输入 S */
    private static final String DEFAULT_HDFS_S = "/mytestdir/ch04/S.txt";
    /** 无命令行参数时使用的默认 HDFS 输出目录（作业成功后交集在此目录下 part-r-* 文件中） */
    private static final String DEFAULT_HDFS_OUT = "/mytestdir/ch04/intersection_out";

    private RelationIntersectionJob() {
    }

    public static void main(String[] args) throws Exception {
        // 先校验参数个数：Java 不把 System.exit 当作“终止后续代码”，final 不宜放在可能未赋值的分支里
        if (args.length != 0 && args.length != 3) {
            System.err.println("用法（二选一）：");
            System.err.println("  1) 不传参数：使用默认路径 " + DEFAULT_HDFS_R + " 、" + DEFAULT_HDFS_S + " 、" + DEFAULT_HDFS_OUT);
            System.err.println("  2) 三个参数：<HDFS上R.txt> <HDFS上S.txt> <HDFS输出目录>");
            System.err.println("示例: hadoop jar app.jar /data/R.txt /data/S.txt /out/intersection");
            System.err.println("说明：交集结果写入 HDFS 输出目录下的 part-r-00000 等文件，请用 hdfs dfs -cat 查看，不会直接打印在本终端。");
            System.exit(1);
        }

        // 0 个参数用默认 HDFS 路径；3 个参数用命令行（此处保证已赋值，编译器可验证）
        final String hdfsPathR = args.length == 0 ? DEFAULT_HDFS_R : args[0];
        final String hdfsPathS = args.length == 0 ? DEFAULT_HDFS_S : args[1];
        final String hdfsOutput = args.length == 0 ? DEFAULT_HDFS_OUT : args[2];

        if (args.length == 0) {
            // 不传参则按实验约定路径跑完全部 MapReduce，结果在 HDFS 上而非当前终端直接打印
            System.out.println("未传入参数，使用默认 HDFS 路径：");
            System.out.println("  R = " + hdfsPathR);
            System.out.println("  S = " + hdfsPathS);
            System.out.println("  输出目录 = " + hdfsOutput);
        }

        Configuration configuration = new Configuration();
        Job job = Job.getInstance(configuration, "relation-r-s-intersection");

        job.setJarByClass(RelationIntersectionJob.class);
        job.setMapperClass(RelationIntersectionMapper.class);
        job.setReducerClass(RelationIntersectionReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        // 输出仅一行一条记录，无 value 列（TextOutputFormat 对 NullWritable 只写 key）
        job.setOutputValueClass(NullWritable.class);

        // 两个输入路径（可为同一目录下不同文件，或任意两个 HDFS 文件）
        FileInputFormat.addInputPath(job, new Path(hdfsPathR));
        FileInputFormat.addInputPath(job, new Path(hdfsPathS));

        Path outputPath = new Path(hdfsOutput);
        // getFileSystem 返回的是 Configuration 缓存的共享 FileSystem，切勿在此 close，
        // 否则同一 JVM 内后续 MapReduce 提交/运行再访问 HDFS 会异常（连接已被关掉）。
        FileSystem fileSystem = outputPath.getFileSystem(configuration);
        if (fileSystem.exists(outputPath)) {
            // 输出目录已存在则删除，避免作业失败
            fileSystem.delete(outputPath, true);
        }
        FileOutputFormat.setOutputPath(job, outputPath);

        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("作业成功。交集结果在 HDFS 目录: " + hdfsOutput);
            System.out.println("查看示例: hdfs dfs -cat " + hdfsOutput + "/part-r-00000");
        }
        System.exit(success ? 0 : 1);
    }

    /**
     * 将每一行数据映射为 (记录内容, 来源关系标记)。
     * 通过当前分片文件名判断来自 R.txt 还是 S.txt。
     */
    public static class RelationIntersectionMapper extends Mapper<Object, Text, Text, Text> {

        /** 复用的输出键，避免频繁分配 */
        private final Text recordKey = new Text();

        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            // 去除 UTF-8 BOM，避免表头匹配失败
            if (!line.isEmpty() && line.charAt(0) == '\uFEFF') {
                line = line.substring(1).trim();
            }
            if (line.isEmpty()) {
                return;
            }
            // 跳过表头行
            if (HEADER_LINE.equals(line) || line.startsWith("name,")) {
                context.getCounter(COUNTER_GROUP, "HEADER_SKIPPED").increment(1);
                return;
            }

            FileSplit fileSplit = (FileSplit) context.getInputSplit();
            String fileName = fileSplit.getPath().getName();

            recordKey.set(line);
            if ("R.txt".equalsIgnoreCase(fileName)) {
                context.write(recordKey, TAG_R);
                context.getCounter(COUNTER_GROUP, "MAP_FROM_R").increment(1);
            } else if ("S.txt".equalsIgnoreCase(fileName)) {
                context.write(recordKey, TAG_S);
                context.getCounter(COUNTER_GROUP, "MAP_FROM_S").increment(1);
            } else {
                // 若文件名不是 R.txt/S.txt，仍按路径片段区分，避免丢数据
                String pathStr = fileSplit.getPath().toString();
                if (pathStr.contains("/R.") || pathStr.endsWith("R.txt")) {
                    context.write(recordKey, TAG_R);
                    context.getCounter(COUNTER_GROUP, "MAP_FROM_R").increment(1);
                } else if (pathStr.contains("/S.") || pathStr.endsWith("S.txt")) {
                    context.write(recordKey, TAG_S);
                    context.getCounter(COUNTER_GROUP, "MAP_FROM_S").increment(1);
                } else {
                    // 无法识别则跳过，防止错误标签
                    context.getCounter(COUNTER_GROUP, "MAP_SKIPPED_UNKNOWN_FILE").increment(1);
                }
            }
        }
    }

    /**
     * 同一记录若同时出现 R 与 S 来源，则输出该记录一行（交集）。
     */
    public static class RelationIntersectionReducer extends Reducer<Text, Text, Text, NullWritable> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            boolean hasR = false;
            boolean hasS = false;
            for (Text tag : values) {
                String t = tag.toString();
                if ("R".equals(t)) {
                    hasR = true;
                } else if ("S".equals(t)) {
                    hasS = true;
                }
                if (hasR && hasS) {
                    break;
                }
            }
            if (hasR && hasS) {
                // 输出：每行一条完整记录，与 job.setOutputValueClass(NullWritable) 一致
                context.write(key, NullWritable.get());
                context.getCounter(COUNTER_GROUP, "INTERSECTION_ROWS").increment(1);
            }
        }
    }
}
