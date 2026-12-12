/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.web;

import org.dbsyncer.common.util.DateFormatUtil;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.mongo.MongoAutoConfiguration;
import org.springframework.boot.info.BuildProperties;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PropertiesLoaderUtils;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Properties;

@EnableAsync
@EnableScheduling
@SpringBootApplication(scanBasePackages = "org.dbsyncer", exclude = {DataSourceAutoConfiguration.class, MongoAutoConfiguration.class})
public class Application {

    public static void main(String[] args) throws IOException {
        useConsoleCharset();
        SpringApplication application = new SpringApplication(Application.class);
        setProperties(application);
        application.run(args);
    }

    /**
     * Windows 控制台代码页和 JVM 默认编码可能不同。启动 Spring 前按当前代码页
     * 包装标准输出和错误输出，避免控制台中文日志乱码。
     */
    private static void useConsoleCharset() {
        String os = System.getProperty("os.name", "");
        if (!os.toLowerCase(Locale.ROOT).contains("windows") || System.console() == null) {
            return;
        }
        Charset charset = windowsConsoleCharset();
        if (charset == null) {
            return;
        }
        try {
            System.setOut(new PrintStream(System.out, true, charset.name()));
            System.setErr(new PrintStream(System.err, true, charset.name()));
        } catch (Exception ignored) {
            // 代码页没有对应字符集时保持 JVM 默认输出。
        }
    }

    private static Charset windowsConsoleCharset() {
        try {
            Process process = new ProcessBuilder("cmd.exe", "/c", "chcp").start();
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            byte[] buffer = new byte[128];
            try (InputStream in = process.getInputStream()) {
                int read;
                while ((read = in.read(buffer)) >= 0) {
                    output.write(buffer, 0, read);
                }
            }
            process.waitFor();
            String text = new String(output.toByteArray(), StandardCharsets.ISO_8859_1);
            int codePage = 0;
            for (int i = 0; i < text.length(); i++) {
                if (text.charAt(i) < '0' || text.charAt(i) > '9') {
                    continue;
                }
                int end = i + 1;
                while (end < text.length() && text.charAt(end) >= '0' && text.charAt(end) <= '9') {
                    end++;
                }
                codePage = Integer.parseInt(text.substring(i, end));
                break;
            }
            if (codePage == 65001) {
                return StandardCharsets.UTF_8;
            }
            if (codePage == 936) {
                return Charset.forName("GBK");
            }
            if (codePage == 54936) {
                return Charset.forName("GB18030");
            }
            if (codePage > 0) {
                return Charset.forName("MS" + codePage);
            }
        } catch (Exception ignored) {
            return null;
        }
        return null;
    }

    private static void setProperties(SpringApplication application) throws IOException {
        Resource location = new ClassPathResource("META-INF/build-info.properties");
        String version = "1.0.0-Release";
        Properties properties = new Properties();
        if (location.exists()) {
            BuildProperties build = new BuildProperties(loadFrom(location, "build"));
            version = build.getVersion();
            String buildTime = build.getTime().atZone(ZoneId.systemDefault()).format(DateFormatUtil.YYYY_MM_DD_HH_MM_SS);
            properties.put("info.app.build.time", buildTime);
        }
        properties.put("info.app.version", version);
        properties.put("info.app.current", Version.CURRENT);
        properties.put("info.app.start.time", LocalDateTime.now().format(DateFormatUtil.YYYY_MM_DD_HH_MM_SS));
        properties.put("spring.thymeleaf.prefix", "classpath:/public/");
        properties.put("management.endpoints.web.base-path", "/app");
        properties.put("management.endpoints.web.exposure.include", "*");
        properties.put("management.endpoint.health.show-details", "always");
        properties.put("management.health.elasticsearch.enabled", false);
        properties.put("management.health.mongo.enabled", false);
        application.setDefaultProperties(properties);
    }

    private static Properties loadFrom(Resource location, String prefix) throws IOException {
        String p = (prefix.endsWith(".") ? prefix : prefix + ".");
        Properties source = PropertiesLoaderUtils.loadProperties(location);
        Properties target = new Properties();
        for (String key : source.stringPropertyNames()) {
            if (key.startsWith(p)) {
                target.put(key.substring(p.length()), source.get(key));
            }
        }
        return target;
    }
}
