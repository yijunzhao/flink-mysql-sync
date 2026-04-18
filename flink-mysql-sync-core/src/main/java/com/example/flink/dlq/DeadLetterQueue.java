package com.example.flink.dlq;

import com.example.flink.model.DataChangeEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 死信队列
 * 用于存储处理失败的消息
 * 
 * 线程安全实现：使用异步写入队列 + 文件锁
 */
public class DeadLetterQueue {
    private static final Logger LOG = LoggerFactory.getLogger(DeadLetterQueue.class);
    private static final int MAX_QUEUE_SIZE = 10000;
    private static final long WRITE_TIMEOUT_MS = 1000;

    private final String outputPath;
    private final ObjectMapper objectMapper;
    private final DateTimeFormatter formatter;
    private final BlockingQueue<DeadLetterMessage> messageQueue;
    private final AtomicBoolean running;
    private final Thread writerThread;

    public DeadLetterQueue(String outputPath) {
        this.outputPath = outputPath;
        this.objectMapper = new ObjectMapper();
        this.formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        this.messageQueue = new LinkedBlockingQueue<>(MAX_QUEUE_SIZE);
        this.running = new AtomicBoolean(true);

        // 确保目录存在
        File dir = new File(outputPath).getParentFile();
        if (dir != null && !dir.exists()) {
            dir.mkdirs();
        }

        // 启动异步写入线程
        this.writerThread = new Thread(this::writeLoop, "dlq-writer");
        this.writerThread.setDaemon(true);
        this.writerThread.start();

        LOG.info("DeadLetterQueue initialized at: {}", outputPath);
    }

    /**
     * 发送消息到死信队列（线程安全）
     *
     * @param event     失败的事件
     * @param error     错误信息
     * @param errorCode 错误代码
     */
    public void send(DataChangeEvent event, Throwable error, String errorCode) {
        if (!running.get()) {
            LOG.warn("DLQ is not running, dropping message");
            return;
        }

        DeadLetterMessage message = DeadLetterMessage.builder()
                .event(event)
                .errorMessage(error != null ? error.getMessage() : "Unknown error")
                .errorClass(error != null ? error.getClass().getName() : "Unknown")
                .errorCode(errorCode)
                .timestamp(System.currentTimeMillis())
                .datetime(LocalDateTime.now().format(formatter))
                .build();

        // 尝试放入队列（非阻塞）
        boolean offered = messageQueue.offer(message);
        if (!offered) {
            // 队列满，尝试直接写入文件（绕过队列）
            LOG.error("DLQ queue is full (max size: {}), attempting direct write", MAX_QUEUE_SIZE);
            try {
                writeToFile(message);
                LOG.warn("Message directly written to DLQ due to queue full");
            } catch (IOException e) {
                LOG.error("Failed to write to DLQ (queue full and direct write failed), message dropped: {}",
                        message.getErrorMessage(), e);
            }
        } else {
            LOG.debug("Message queued for DLQ: {}", message.getErrorMessage());
        }
    }

    /**
     * 发送消息到死信队列（简化版）
     *
     * @param event 失败的事件
     * @param error 错误信息
     */
    public void send(DataChangeEvent event, Throwable error) {
        send(event, error, "PROCESSING_ERROR");
    }

    /**
     * 异步写入循环
     */
    private void writeLoop() {
        while (running.get() || !messageQueue.isEmpty()) {
            try {
                DeadLetterMessage message = messageQueue.poll(100, TimeUnit.MILLISECONDS);
                if (message != null) {
                    writeToFile(message);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("Error writing to DLQ", e);
            }
        }
    }

    /**
     * 写入文件（使用文件锁保证线程安全）
     */
    private void writeToFile(DeadLetterMessage message) throws IOException {
        String json = objectMapper.writeValueAsString(message);

        Path path = Paths.get(outputPath);

        // 使用文件锁保证多进程/线程安全
        try (FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {

            FileLock lock = null;
            try {
                // 获取文件锁（非阻塞）
                lock = channel.tryLock();
                if (lock == null) {
                    // 如果获取不到锁，使用备用方案
                    fallbackWrite(json);
                    return;
                }

                // 写入数据
                channel.write(java.nio.ByteBuffer.wrap((json + System.lineSeparator()).getBytes()));

            } finally {
                if (lock != null) {
                    lock.release();
                }
            }
        }

        LOG.warn("Message written to DLQ: {}", message.getErrorMessage());
    }

    /**
     * 备用写入方案（当文件锁获取失败时）
     */
    private void fallbackWrite(String json) {
        // 使用同步块和文件追加模式
        synchronized (this) {
            try (PrintWriter writer = new PrintWriter(new FileWriter(outputPath, true))) {
                writer.println(json);
            } catch (IOException e) {
                LOG.error("Failed to write to DLQ (fallback)", e);
            }
        }
    }

    /**
     * 关闭 DLQ
     */
    public void close() {
        LOG.info("Closing DeadLetterQueue...");
        running.set(false);

        // 等待写入完成
        try {
            writerThread.join(WRITE_TIMEOUT_MS);
            if (writerThread.isAlive()) {
                writerThread.interrupt();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // 处理剩余消息
        int remaining = messageQueue.size();
        if (remaining > 0) {
            LOG.warn("DLQ has {} remaining messages, flushing...", remaining);
            DeadLetterMessage message;
            while ((message = messageQueue.poll()) != null) {
                try {
                    writeToFile(message);
                } catch (IOException e) {
                    LOG.error("Failed to flush remaining message to DLQ", e);
                }
            }
        }

        LOG.info("DeadLetterQueue closed");
    }

    /**
     * 获取队列中待处理的消息数量
     */
    public int getPendingCount() {
        return messageQueue.size();
    }

    /**
     * 死信消息
     */
    public static class DeadLetterMessage {
        private DataChangeEvent event;
        private String errorMessage;
        private String errorClass;
        private String errorCode;
        private long timestamp;
        private String datetime;

        public static Builder builder() {
            return new Builder();
        }

        // Getters
        public DataChangeEvent getEvent() { return event; }
        public String getErrorMessage() { return errorMessage; }
        public String getErrorClass() { return errorClass; }
        public String getErrorCode() { return errorCode; }
        public long getTimestamp() { return timestamp; }
        public String getDatetime() { return datetime; }

        public static class Builder {
            private DeadLetterMessage message = new DeadLetterMessage();

            public Builder event(DataChangeEvent event) {
                message.event = event;
                return this;
            }

            public Builder errorMessage(String errorMessage) {
                message.errorMessage = errorMessage;
                return this;
            }

            public Builder errorClass(String errorClass) {
                message.errorClass = errorClass;
                return this;
            }

            public Builder errorCode(String errorCode) {
                message.errorCode = errorCode;
                return this;
            }

            public Builder timestamp(long timestamp) {
                message.timestamp = timestamp;
                return this;
            }

            public Builder datetime(String datetime) {
                message.datetime = datetime;
                return this;
            }

            public DeadLetterMessage build() {
                return message;
            }
        }
    }
}
