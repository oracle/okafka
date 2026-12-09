package org.oracle.okafka.common.errors;

import java.sql.SQLException;

/** 
 * Indicates that an expected database record was not found.
 */
public class RecordNotFoundSQLException extends SQLException {
	public RecordNotFoundSQLException(String message) {
        super(message);
    }
}
