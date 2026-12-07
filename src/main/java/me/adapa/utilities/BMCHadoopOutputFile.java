package me.adapa.utilities;

import com.oracle.bmc.hdfs.BmcFilesystem;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;

public class BMCHadoopOutputFile implements OutputFile {
    // need to supply a buffer size when setting block size. this is the default
    // for hadoop 1 to present. copying it avoids loading DFSConfigKeys.
    private static final int DFS_BUFFER_SIZE_DEFAULT = 4096;

    private static final Set<String> BLOCK_FS_SCHEMES = new HashSet<String>();
    static {
        BLOCK_FS_SCHEMES.add("hdfs");
        BLOCK_FS_SCHEMES.add("webhdfs");
        BLOCK_FS_SCHEMES.add("viewfs");
    }

    // visible for testing
    public static Set<String> getBlockFileSystems() {
        return BLOCK_FS_SCHEMES;
    }

    private static boolean supportsBlockSize(FileSystem fs) {
        return BLOCK_FS_SCHEMES.contains(fs.getUri().getScheme());
    }

    private final FileSystem fs;
    private final Path path;
    private final Configuration conf;

    public static BMCHadoopOutputFile fromPath(URI uri, Configuration conf)
            throws IOException {
        BmcFilesystem bmcFilesystem = new BmcFilesystem();
        bmcFilesystem.initialize(uri,conf);
        Path path = new Path(uri);
        FileSystem fs = path.getFileSystem(conf);
        return new BMCHadoopOutputFile(fs, fs.makeQualified(path), conf);
    }

    private BMCHadoopOutputFile(FileSystem fs, Path path, Configuration conf) {
        this.fs = fs;
        this.path = path;
        this.conf = conf;
    }

    public Configuration getConfiguration() {
        return conf;
    }

    @Override
    public PositionOutputStream create(long blockSizeHint) throws IOException {
        return HadoopStreams.wrap(fs.create(path, false /* do not overwrite */,
                DFS_BUFFER_SIZE_DEFAULT, fs.getDefaultReplication(path),
                Math.max(fs.getDefaultBlockSize(path), blockSizeHint)));
    }

    @Override
    public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
        return HadoopStreams.wrap(fs.create(path, true /* overwrite if exists */,
                DFS_BUFFER_SIZE_DEFAULT, fs.getDefaultReplication(path),
                Math.max(fs.getDefaultBlockSize(path), blockSizeHint)));
    }

    @Override
    public boolean supportsBlockSize() {
        return supportsBlockSize(fs);
    }

    @Override
    public long defaultBlockSize() {
        return fs.getDefaultBlockSize(path);
    }

    @Override
    public String getPath() {
        return toString();
    }

    @Override
    public String toString() {
        return path.toString();
    }
}
