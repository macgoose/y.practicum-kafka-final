package ru.practicum.marketplace.ingest;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class HdfsBatchWriter {

    private static final Logger log = LoggerFactory.getLogger(HdfsBatchWriter.class);
    private final ObjectMapper json = new ObjectMapper();
    private final FileContext hdfs;

    HdfsBatchWriter(FileContext hdfs) {
        this.hdfs = hdfs;
    }

    void write(Path directory, String range, List<ObjectNode> rows) throws IOException {
        hdfs.mkdir(directory, FsPermission.getDirDefault(), true);
        Path destination = new Path(directory, range + ".jsonl");
        Path temporary = new Path(directory, "." + range + "-" + UUID.randomUUID() + ".tmp");

        try {
            try (var output = hdfs.create(temporary, EnumSet.of(CreateFlag.CREATE));
                 var writer = new BufferedWriter(new OutputStreamWriter(output, StandardCharsets.UTF_8))) {
                for (ObjectNode row : rows) {
                    writer.write(json.writeValueAsString(row));
                    writer.newLine();
                }
            }
            try {
                hdfs.rename(temporary, destination, Options.Rename.NONE);
            } catch (FileAlreadyExistsException e) {
                log.info("HDFS already contains {}", destination);
            }
        } finally {
            hdfs.delete(temporary, false);
        }
    }
}
