//package org.example.hdfs;
//
//import org.apache.hadoop.conf.Configuration;
//import org.apache.hadoop.fs.FileSystem;
//import org.apache.hadoop.fs.Path;
//
//import java.io.IOException;
//import java.net.URI;
//import java.nio.charset.StandardCharsets;
//import java.nio.file.Files;
//
///**
// * 实验：在本地创建学号文件，通过 HDFS API 上传到 /mytestdir，再下载到当前用户主目录。
// * 姓名拼音：chenjie；学号：202308764104。
// */
//public final class HdfsUploadDownloadApp {
//
//    /** 默认 NameNode 地址，需与 core-site.xml 中 fs.defaultFS 一致（伪分布式常用 localhost:9000） */
//    private static final String DEFAULT_FS = "hdfs://localhost:9000";
//
//    /** 学号，作为本地与 HDFS 上的文件名 */
//    private static final String STUDENT_ID_FILE_NAME = "202308764104";
//
//    /** HDFS 目标目录 */
//    private static final String HDFS_TARGET_DIR = "/mytestdir";
//
//    private HdfsUploadDownloadApp() {
//    }
//
//    public static void main(String[] args) throws Exception {
//        // 可通过第一个参数覆盖 NameNode 地址，例如：hdfs://master:9000
//        String nameNodeUri = args.length > 0 ? args[0] : DEFAULT_FS;
//
//        Configuration configuration = new Configuration();
//        configuration.set("fs.defaultFS", nameNodeUri);
//        configuration.set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem");
//
//        String localUserName = System.getProperty("user.name");
//        FileSystem fileSystem = FileSystem.get(URI.create(nameNodeUri), configuration, localUserName);
//
//        try {
//            runUploadAndDownload(fileSystem);
//        } finally {
//            fileSystem.close();
//        }
//    }
//
//    /**
//     * 创建本地学号文件、上传至 HDFS、再下载到用户主目录。
//     */
//    private static void runUploadAndDownload(FileSystem fileSystem) throws IOException {
//        // 在用户主目录下生成临时本地源文件（学号为文件名）
//        java.nio.file.Path localSourcePath = java.nio.file.Paths.get(
//                System.getProperty("user.home"), STUDENT_ID_FILE_NAME);
//
//        // 写入示例内容（实验可改为任意说明文字）
//        String content = "姓名拼音：chenjie\n学号：" + STUDENT_ID_FILE_NAME + "\nHDFS API 上传下载实验\n";
//        Files.write(localSourcePath, content.getBytes(StandardCharsets.UTF_8));
//
//        Path hdfsDirPath = new Path(HDFS_TARGET_DIR);
//        if (!fileSystem.exists(hdfsDirPath)) {
//            // 若目录不存在则创建
//            fileSystem.mkdirs(hdfsDirPath);
//        }
//
//        Path hdfsFilePath = new Path(HDFS_TARGET_DIR + "/" + STUDENT_ID_FILE_NAME);
//        Path localSourceHadoopPath = new Path(localSourcePath.toUri());
//
//        // 本地 -> HDFS：上传（覆盖同名文件）
//        fileSystem.copyFromLocalFile(false, true, localSourceHadoopPath, hdfsFilePath);
//        System.out.println("已上传至 HDFS: " + hdfsFilePath);
//
//        // 下载目标：当前用户主目录（Linux 上一般为 /home/用户名，与实验说明中 hadoop 用户对应）
//        Path localDownloadPath = new Path(System.getProperty("user.home") + "/" + STUDENT_ID_FILE_NAME);
//
//        // HDFS -> 本地：下载到主目录（覆盖本地同名文件）
//        fileSystem.copyToLocalFile(false, hdfsFilePath, localDownloadPath, true);
//        System.out.println("已下载到本地: " + localDownloadPath);
//
//        // 控制台回显 HDFS 上文件前几行，便于核对
//        try (org.apache.hadoop.fs.FSDataInputStream inputStream = fileSystem.open(hdfsFilePath)) {
//            byte[] buffer = new byte[1024];
//            int read = inputStream.read(buffer);
//            if (read > 0) {
//                System.out.println("HDFS 文件内容预览:\n" + new String(buffer, 0, read, StandardCharsets.UTF_8));
//            }
//        }
//    }
//}
