package ai.multica.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpOutputMessage;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import java.util.Map;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@RestControllerAdvice
class HttpResponses implements WebMvcConfigurer {
    @Override
    public void configureContentNegotiation(ContentNegotiationConfigurer configurer) {
        configurer.ignoreAcceptHeader(true).defaultContentType(MediaType.APPLICATION_JSON);
    }

    @Bean
    MappingJackson2HttpMessageConverter jsonResponses(ObjectMapper mapper) {
        return new MappingJackson2HttpMessageConverter(mapper) {
            @Override
            protected void writeInternal(Object value, Type type, HttpOutputMessage output) throws IOException {
                // Match encoding/json's HTML-safe strings, final newline and UTF-8 byte length.
                String json = GoJson.htmlSafe(mapper.writeValueAsString(value));
                byte[] body = (json + "\n").getBytes(StandardCharsets.UTF_8);
                output.getHeaders().setContentLength(body.length);
                output.getBody().write(body);
            }
        };
    }

    @ExceptionHandler(NoHandlerFoundException.class)
    ResponseEntity<String> notFound() {
        return ResponseEntity.status(404).header("X-Content-Type-Options", "nosniff")
                .contentType(new MediaType("text", "plain", StandardCharsets.UTF_8)).body("404 page not found\n");
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<Void> methodNotAllowed(HttpRequestMethodNotSupportedException exception) {
        return ResponseEntity.status(405).headers(exception.getHeaders()).build();
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    ResponseEntity<Map<String, String>> uploadTooLarge() {
        return ResponseEntity.status(413).body(Map.of("error", "file exceeds the 100 MiB upload limit"));
    }
}
