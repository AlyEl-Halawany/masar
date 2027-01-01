package io.masar.fulfilment.api;

import io.masar.fulfilment.api.dto.ErrorResponse;
import io.masar.fulfilment.service.DeadLetterAlreadyReplayedException;
import io.masar.fulfilment.service.DeadLetterNotFoundException;
import io.masar.fulfilment.service.FulfilmentNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(FulfilmentNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleFulfilmentNotFound(FulfilmentNotFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ErrorResponse.of("fulfilment_not_found", e.getMessage()));
    }

    @ExceptionHandler(DeadLetterNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(DeadLetterNotFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ErrorResponse.of("dead_letter_not_found", e.getMessage()));
    }

    @ExceptionHandler(DeadLetterAlreadyReplayedException.class)
    public ResponseEntity<ErrorResponse> handleAlreadyReplayed(DeadLetterAlreadyReplayedException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ErrorResponse.of("already_replayed", e.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleUnexpected(Exception e) {
        log.error("unhandled error while serving a request", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ErrorResponse.of("internal_error", "the request could not be completed"));
    }
}
