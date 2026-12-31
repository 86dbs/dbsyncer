package org.dbsyncer.sdk.model;

/**
 * 增量偏移量
 *
 * @version 1.0.0
 * @author AE86
 * @date 2023-08-23 20:00
 */
public final class ChangedOffset {

    /**
     * 驱动ID
     */
    private String taskId;

    /**
     * 增量文件名称
     */
    private String nextFileName;

    /**
     * 增量偏移量
     */
    private Object position;

    /**
     * 同步连续序号
     */
    private long seq;

    // 仅在本进程内跟踪源端事务，禁止随位点序列化。
    private static final Runnable COMPLETED = () -> { };
    private transient Runnable completion;

    public void onCompletion(Runnable completion) {
        this.completion = completion;
    }

    public boolean tracksCompletion() {
        return completion != null;
    }

    public void complete() {
        Runnable callback = completion;
        if (callback != null) {
            completion = COMPLETED;
            callback.run();
        }
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getNextFileName() {
        return nextFileName;
    }

    public void setNextFileName(String nextFileName) {
        this.nextFileName = nextFileName;
    }

    public Object getPosition() {
        return position;
    }

    public void setPosition(Object position) {
        this.position = position;
    }

    public long getSeq() {
        return seq;
    }

    public void setSeq(long seq) {
        this.seq = seq;
    }
}
