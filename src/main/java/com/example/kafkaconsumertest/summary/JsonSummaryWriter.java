package com.example.kafkaconsumertest.summary;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Writes a run summary as JSON.
 */
public final class JsonSummaryWriter {

    private final ObjectMapper objectMapper;

    /**
     * Creates a JSON summary writer with JSR-310 support.
     */
    public JsonSummaryWriter() {
        this.objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    /**
     * Writes a run summary to a JSON file.
     *
     * @param summary     run summary
     * @param outputPath  destination file
     * @throws IOException when writing fails
     */
    public void write(final RunSummary summary, final Path outputPath) throws IOException {
        objectMapper.writerWithDefaultPrettyPrinter().writeValue(outputPath.toFile(), summary);
    }
}
