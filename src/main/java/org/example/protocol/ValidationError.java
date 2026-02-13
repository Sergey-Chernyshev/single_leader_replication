package org.example.protocol;

import org.example.protocol.ProtocolConstants.ErrorCode;

public record ValidationError(ErrorCode errorCode, String message) {
}
