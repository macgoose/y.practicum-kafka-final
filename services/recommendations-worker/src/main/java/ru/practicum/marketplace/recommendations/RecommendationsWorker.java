package ru.practicum.marketplace.recommendations;

import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;

public final class RecommendationsWorker implements VoidFunction2<Dataset<Row>, Long> {
    private final String results;
    private final String sql;

    private RecommendationsWorker(String root, String template) {
        results = root + "/recommendations";
        sql = template.replace("${hivevar:products_path}", root + "/products")
                .replace("${hivevar:requests_path}", root + "/client-requests")
                .replace("${hivevar:request_source}", "pending_requests")
                .replace("${hivevar:top_n}", "10");
    }

    public static void main(String[] args) throws IOException, StreamingQueryException, TimeoutException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected <analytics-root-uri> <recommendations.sql>");
        }
        String root = new Path(args[0]).toString();
        var worker = new RecommendationsWorker(root, Files.readString(java.nio.file.Path.of(args[1])));
        try (var spark = SparkSession.builder().appName("recommendations-worker").getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            spark.readStream()
                    .schema("payload STRUCT<request_id: STRING, type: STRING, user_id: STRING>")
                    .option("recursiveFileLookup", "true")
                    .option("pathGlobFilter", "*.jsonl")
                    .option("mode", "FAILFAST")
                    .json(root + "/client-requests")
                    .where("payload.type = 'RECOMMENDATIONS_REQUESTED'")
                    .writeStream()
                    .option("checkpointLocation", worker.results + "/checkpoint")
                    .trigger(Trigger.ProcessingTime(5, TimeUnit.SECONDS))
                    .foreachBatch(worker)
                    .start()
                    .awaitTermination();
        }
    }

    @Override
    public void call(Dataset<Row> batch, Long batchId) throws IOException {
        if (batch.isEmpty()) {
            return;
        }
        var spark = batch.sparkSession();
        var output = new Path(results, "outbox/" + batchId);
        var fs = output.getFileSystem(spark.sparkContext().hadoopConfiguration());
        // Spark can replay a completed batch after a crash before the checkpoint commit.
        if (fs.exists(new Path(output, "_SUCCESS")) || fs.exists(new Path(results, "published/" + batchId))) {
            return;
        }
        batch.createOrReplaceTempView("pending_requests");
        for (String statement : sql.replace("${hivevar:output_path}", output.toString()).split(";")) {
            if (!statement.isBlank()) {
                spark.sql(statement);
            }
        }
    }
}
