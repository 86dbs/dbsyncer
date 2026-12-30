package org.dbsyncer.connector.elasticsearch;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.ContentDecoder;
import org.apache.http.nio.IOControl;
import org.apache.http.nio.entity.ContentInputStream;
import org.apache.http.nio.protocol.AbstractAsyncResponseConsumer;
import org.apache.http.nio.util.SharedInputBuffer;
import org.apache.http.protocol.HttpContext;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.model.Table;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.client.Cancellable;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseListener;
import org.elasticsearch.client.RestClient;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/** 只解析 _alias 顶层物理索引名。别名解析结果仍需按真实索引名复核。 */
final class ESIndexCatalog {
    private static final int MAX_PATH = 3000;
    private static final Pattern SAFE_NAME = Pattern.compile("[a-z0-9][a-z0-9._-]*");
    private static final Pattern SAFE_KEYWORD = Pattern.compile("[a-z0-9._-]+");
    private static final JsonFactory JSON = new JsonFactory()
            .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
            .disable(JsonParser.Feature.AUTO_CLOSE_SOURCE);
    private final RestClient client;

    ESIndexCatalog(RestClient client) {
        this.client = client;
    }

    void scan(String text, boolean fuzzy, Consumer<Table> consumer) {
        String key = text == null ? "" : text.toLowerCase(Locale.ROOT);
        String selector = "";
        if (key.length() <= MAX_PATH) {
            if (fuzzy && SAFE_KEYWORD.matcher(key).matches()) {
                selector = "*" + key + "*";
            } else if (!fuzzy && SAFE_NAME.matcher(key).matches()) {
                selector = key;
            }
        }
        String upper = key.toUpperCase(Locale.ROOT);
        read(selector, name -> {
            if (text == null || (fuzzy ? name.toUpperCase(Locale.ROOT).contains(upper) : name.equals(text))) {
                consumer.accept(table(name));
            }
        });
    }

    List<Table> lookup(List<String> names) {
        Set<String> keys = new LinkedHashSet<>();
        for (String name : names) {
            keys.add(name.toLowerCase(Locale.ROOT));
        }
        List<Table> tables = new ArrayList<>();
        // 非安全路径字符不拼接进 URL，回退一次流式过滤。
        if (keys.stream().anyMatch(k -> k.length() > MAX_PATH || !SAFE_NAME.matcher(k).matches())) {
            Set<String> upper = new HashSet<>();
            names.forEach(name -> upper.add(name.toUpperCase(Locale.ROOT)));
            read("", name -> {
                if (upper.contains(name.toUpperCase(Locale.ROOT))) {
                    tables.add(table(name));
                }
            });
            return tables;
        }
        Set<String> remaining = new HashSet<>(keys);
        Consumer<String> collect = name -> {
            if (remaining.remove(name)) {
                tables.add(table(name));
            }
        };
        StringBuilder group = new StringBuilder();
        for (String key : keys) {
            if (group.length() + key.length() + 1 > MAX_PATH && group.length() > 0) {
                read(group.toString(), collect);
                group.setLength(0);
            }
            if (group.length() > 0) {
                group.append(',');
            }
            group.append(key);
        }
        if (group.length() > 0) {
            read(group.toString(), collect);
        }
        return tables;
    }

    private Table table(String name) {
        Table table = new Table();
        table.setName(name);
        table.setType(TableTypeEnum.TABLE.getCode());
        return table;
    }

    private void read(String selector, Consumer<String> consumer) {
        Request request = new Request("GET", selector.isEmpty() ? "/_alias" : "/" + selector + "/_alias");
        request.addParameter("ignore_unavailable", "true");
        request.addParameter("allow_no_indices", "true");
        AliasStream stream = new AliasStream();
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder();
        options.setHttpAsyncResponseConsumerFactory(() -> new AliasResponse(stream));
        request.setOptions(options);
        Cancellable call = client.performRequestAsync(request, stream);
        try (JsonParser parser = JSON.createParser(new ContentInputStream(stream.buffer))) {
            JsonToken token = parser.nextToken();
            if (token != JsonToken.START_OBJECT) {
                throw new IOException("Invalid Elasticsearch alias response");
            }
            while ((token = parser.nextToken()) == JsonToken.FIELD_NAME) {
                String name = parser.getCurrentName();
                if (parser.nextToken() != JsonToken.START_OBJECT) {
                    throw new IOException("Invalid Elasticsearch index metadata");
                }
                parser.skipChildren();
                if (!name.startsWith(".")) {
                    consumer.accept(name);
                }
            }
            if (token != JsonToken.END_OBJECT || parser.nextToken() != null) {
                throw new IOException("Incomplete Elasticsearch alias response");
            }
        } catch (IOException e) {
            throw new ElasticsearchException(stream.failure == null ? e : stream.failure);
        } finally {
            call.cancel();
            stream.buffer.shutdown();
        }
    }

    /** 仅在调用线程解析和执行回调，避免数据库访问阻塞 ES 的 I/O 线程。 */
    private static final class AliasStream implements ResponseListener {
        private final SharedInputBuffer buffer = new SharedInputBuffer(64 * 1024);
        private volatile Exception failure;

        @Override
        public void onSuccess(Response response) {
            buffer.close();
        }

        @Override
        public void onFailure(Exception exception) {
            failure = exception;
            buffer.close();
        }
    }

    private static final class AliasResponse extends AbstractAsyncResponseConsumer<HttpResponse> {
        private final AliasStream stream;
        private HttpResponse response;
        private ByteBuffer error;

        private AliasResponse(AliasStream stream) {
            this.stream = stream;
        }

        @Override
        protected void onResponseReceived(HttpResponse response) {
            this.response = response;
            if (response.getStatusLine().getStatusCode() != 200) {
                error = ByteBuffer.allocate(8192);
            }
        }

        @Override
        protected void onEntityEnclosed(HttpEntity entity, ContentType type) {
        }

        @Override
        protected void onContentReceived(ContentDecoder decoder, IOControl control) throws IOException {
            if (error == null) {
                stream.buffer.consumeContent(decoder, control);
            } else {
                // 认证失败或重试响应不能混入目录流。
                error.clear();
                decoder.read(error);
            }
        }

        @Override
        protected HttpResponse buildResult(HttpContext context) {
            response.setEntity(null);
            return response;
        }

        @Override
        protected void releaseResources() {
        }
    }
}
