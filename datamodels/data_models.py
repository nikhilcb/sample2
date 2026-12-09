import json
import logging
import ssl
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

import pg8000.dbapi


logger = logging.getLogger(__name__)


def _normalize_db_config(db_config: Mapping[str, Any]) -> dict[str, Any]:
    config = dict(db_config)
    if "dbname" in config:
        if "database" in config:
            raise ValueError("Specify only one of 'dbname' and 'database'")
        config["database"] = config.pop("dbname")
    if "connect_timeout" in config:
        if "timeout" in config:
            raise ValueError("Specify only one of 'connect_timeout' and 'timeout'")
        config["timeout"] = config.pop("connect_timeout")
    if "sslmode" in config:
        if "ssl_context" in config:
            raise ValueError("Specify only one of 'sslmode' and 'ssl_context'")
        sslmode = config.pop("sslmode")
        config["ssl_context"] = (
            False if sslmode == "disable" else ssl.create_default_context()
        )
    if "ssl" in config:
        if "ssl_context" in config:
            raise ValueError("Specify only one of 'ssl' and 'ssl_context'")
        config["ssl_context"] = config.pop("ssl")
    return config


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _column_identifier(column: str) -> str:
    return _quote_identifier(column.lower())


class _ExecutionResult:
    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount


def _command_count(result: _ExecutionResult) -> int:
    return result.rowcount


class _TableAgent:
    table_name = ""
    allowed_fields: set[str] = set()
    schema_sql = ""
    create_result: Any = None
    insert_result: Any = None

    def __init__(
        self, db_config: Mapping[str, Any], table_name: str | None = None
    ) -> None:
        self.db_config = _normalize_db_config(db_config)
        if table_name is not None:
            self.table_name = table_name

    @property
    def quoted_table(self) -> str:
        return _quote_identifier(self.table_name)

    def _connect(self):
        return pg8000.dbapi.connect(**self.db_config)

    def validate_input(self, data: Mapping[str, Any]) -> None:
        if not data:
            raise ValueError("At least one field is required")
        invalid_fields = set(data) - self.allowed_fields
        if invalid_fields:
            raise ValueError(f"Invalid fields: {invalid_fields}")

    def _execute(
        self,
        operation: str,
        query: str,
        values: tuple[Any, ...] = (),
        *,
        raise_on_error: bool = False,
    ) -> _ExecutionResult | None:
        connection = None
        cursor = None
        try:
            connection = self._connect()
            cursor = connection.cursor()
            cursor.execute(query, values)
            connection.commit()
            return _ExecutionResult(cursor.rowcount)
        except Exception:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    logger.exception("Rollback failed after %s", operation)
            logger.exception(
                "Database operation failed: %s on table %s",
                operation,
                self.table_name,
            )
            if raise_on_error:
                raise
            return None
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    logger.exception("Failed to close cursor after %s", operation)
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Failed to close connection after %s", operation)

    def _insert_query(
        self, columns: list[str], json_columns: set[str] | None = None
    ) -> str:
        quoted_columns = ", ".join(_column_identifier(column) for column in columns)
        json_columns = json_columns or set()
        placeholders = ", ".join(
            "%s::jsonb" if column in json_columns else "%s"
            for column in columns
        )
        return (
            f"INSERT INTO {self.quoted_table} ({quoted_columns}) "
            f"VALUES ({placeholders})"
        )

    def create_table(self, *, raise_on_error: bool = False) -> Any:
        """Create the table; reset scripts can opt into fail-fast errors."""
        query = self.schema_sql.replace("__TABLE__", self.quoted_table)
        result = self._execute("create table", query, raise_on_error=raise_on_error)
        if result is None:
            return False if self.create_result is not None else None
        return self.create_result

    def delete_table(self, *, raise_on_error: bool = False) -> None:
        """Drop only this table, without cascading to dependent objects."""
        self._execute(
            "delete table",
            f"DROP TABLE IF EXISTS {self.quoted_table};",
            raise_on_error=raise_on_error,
        )

    def insert_data(self, data: dict[str, Any]) -> Any:
        self.validate_input(data)
        query = self._insert_query(list(data))
        result = self._execute("insert data", query, tuple(data.values()))
        if result is None:
            return False if self.insert_result is not None else None
        return self.insert_result


class EnquiryLineItemAgent(_TableAgent):
    table_name = "enquiry_line_item"
    allowed_fields = {
        "enquiry_line_item_id",
        "enquiry_id",
        "enquiry_mail_id",
        "alstom_enquiry_no",
        "material_no",
        "manufacturer_article_number",
        "manufacturer_name",
        "document_number",
        "quantity",
        "unit",
        "delivery_address",
        "offer_submission_deadline",
        "validity_period",
        "delivery_date",
        "product_component_description",
        "line_item_status",
        "mail_subject",
    }
    schema_sql = """
        CREATE TABLE IF NOT EXISTS __TABLE__ (
            enquiry_line_item_id TEXT PRIMARY KEY,
            enquiry_id TEXT,
            enquiry_mail_id TEXT NOT NULL,
            alstom_enquiry_no TEXT,
            material_no TEXT,
            manufacturer_article_number TEXT,
            manufacturer_name TEXT,
            document_number TEXT,
            quantity TEXT,
            unit TEXT,
            delivery_address TEXT,
            offer_submission_deadline TEXT,
            validity_period TEXT,
            delivery_date TEXT,
            product_component_description TEXT,
            line_item_status TEXT,
            mail_subject TEXT,
            FOREIGN KEY (enquiry_id) REFERENCES enquiry(Enquiry_id)
        );
    """

    def delete_line_item_by_mail_and_status(
        self, enquiry_mail_id: str, line_item_status: str
    ) -> int:
        query = (
            f"DELETE FROM {self.quoted_table} "
            "WHERE enquiry_mail_id = %s AND line_item_status = %s"
        )
        cursor = self._execute(
            "delete line items", query, (enquiry_mail_id, line_item_status)
        )
        return _command_count(cursor) if cursor is not None else 0

    def update_line_item_status(
        self, enquiry_line_item_id: str, line_item_status: str
    ) -> bool:
        query = (
            f"UPDATE {self.quoted_table} SET line_item_status = %s "
            "WHERE enquiry_line_item_id = %s"
        )
        cursor = self._execute(
            "update line-item status",
            query,
            (line_item_status, enquiry_line_item_id),
        )
        return cursor is not None and _command_count(cursor) > 0


class EnquiryAgent(_TableAgent):
    table_name = "enquiry"
    allowed_fields = {
        "Enquiry_id",
        "Mail_id",
        "Enquiry_date",
        "Enquiry_timestamp",
        "Mail_subject",
        "Enquiry_status",
        "Sender_email",
        "Receiver_email",
        "Enquiry_site_name",
        "Email_link",
    }
    schema_sql = """
        CREATE TABLE IF NOT EXISTS __TABLE__ (
            Enquiry_id TEXT PRIMARY KEY,
            Mail_id TEXT NOT NULL UNIQUE,
            Enquiry_date TEXT,
            Enquiry_timestamp TEXT,
            Mail_subject TEXT,
            Enquiry_status TEXT,
            Sender_email TEXT,
            Receiver_email TEXT,
            Enquiry_site_name TEXT,
            Email_link TEXT
        );
    """
    create_result = True
    insert_result = True

    def update_enquiry_status(self, mail_id: str, enquiry_status: str) -> bool:
        query = (
            f"UPDATE {self.quoted_table} SET enquiry_status = %s "
            "WHERE mail_id = %s"
        )
        cursor = self._execute(
            "update enquiry status", query, (enquiry_status, mail_id)
        )
        return cursor is not None and _command_count(cursor) > 0


    def get_enquiry_status(self, mail_id: str) -> str | None:
        query = (
            f"SELECT enquiry_status "
            f"FROM {self.quoted_table} "
            "WHERE mail_id = %s "
            "LIMIT 1"
        )

        connection = None
        cursor = None

        try:
            connection = pg8000.dbapi.connect(**self.db_config)
            cursor = connection.cursor()

            cursor.execute(query, (mail_id,))
            row = cursor.fetchone()

            if row is None:
                return None

            return row[0]

        except Exception:
            logger.exception("Database operation failed: get enquiry status")
            return None

        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    logger.exception("Failed to close enquiry-status cursor")

            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Failed to close enquiry-status connection")


class EmailMetadata(_TableAgent):
    table_name = "email_metadata"
    allowed_fields = {
        "mail_id",
        "site_email",
        "country",
        "received_date_time",
        "has_attachments",
        "internet_message_id",
        "subject",
        "body_content",
        "importance",
        "conversation_id",
        "sender",
        "to_recipients",
        "cc_recipients",
        "bcc_recipients",
        "reply_to",
        "is_ignored",
        "is_deleted",
        "email_body_view",
        "attachments_link",
        "sharepoint_email_view_link",
        "sharepoint_attachment_link",
    }
    schema_sql = """
        CREATE TABLE __TABLE__ (
            id BIGSERIAL PRIMARY KEY,
            mail_id TEXT NOT NULL,
            site_email TEXT NOT NULL,
            country VARCHAR(100),
            received_date_time TIMESTAMP,
            has_attachments BOOLEAN,
            internet_message_id TEXT,
            subject TEXT,
            body_content TEXT,
            importance VARCHAR(20),
            conversation_id TEXT,
            sender TEXT,
            to_recipients JSONB,
            cc_recipients JSONB,
            bcc_recipients JSONB,
            reply_to JSONB,
            is_ignored BOOLEAN DEFAULT FALSE,
            is_deleted BOOLEAN DEFAULT FALSE,
            email_body_view TEXT,
            attachments_link TEXT,
            sharepoint_email_view_link TEXT,
            sharepoint_attachment_link TEXT,
            UNIQUE (mail_id, site_email)
        );
    """
    create_result = True
    insert_result = True

    def insert_data(self, data: dict[str, Any]) -> bool:
        self.validate_input(data)
        encoded = {
            key: json.dumps(value) if key in {
                "to_recipients",
                "cc_recipients",
                "bcc_recipients",
                "reply_to",
            } and not isinstance(value, str) and value is not None else value
            for key, value in data.items()
        }
        json_columns = {"to_recipients", "cc_recipients", "bcc_recipients", "reply_to"}
        query = self._insert_query(list(encoded), json_columns & set(encoded))
        result = self._execute(
            "insert email metadata", query, tuple(encoded.values())
        )
        return result is not None

    def update_data(
        self,
        mail_id: str,
        data: dict[str, Any],
    ) -> bool:
        self.validate_input(data)

        encoded = {
            key: json.dumps(value)
            if key in {
                "to_recipients",
                "cc_recipients",
                "bcc_recipients",
                "reply_to",
            }
            and not isinstance(value, str)
            and value is not None
            else value
            for key, value in data.items()
        }

        json_columns = {
            "to_recipients",
            "cc_recipients",
            "bcc_recipients",
            "reply_to",
        }

        query = self._update_query(
            list(encoded),
            json_columns & set(encoded),
        )

        params = tuple(encoded.values()) + (mail_id,)

        result = self._execute(
            "update email metadata",
            query,
            params,
        )

        return result is not None

    def _update_query(
        self,
        columns: list[str],
        json_columns: set[str],
    ) -> str:
        set_clause = []

        for col in columns:
            if col in json_columns:
                set_clause.append(f"{col} = %s::jsonb")
            else:
                set_clause.append(f"{col} = %s")

        return f"""
            UPDATE email_metadata
            SET {", ".join(set_clause)}
            WHERE mail_id = %s
        """


class EnquirySummaryAgent(_TableAgent):
    table_name = "summary_data"
    allowed_fields = {
        "enquiry_line_item_id",
        "enquiry_id",
        "enquiry_mail_id",
        "enquiry_name",
        "alstom_enquiry_no",
        "material_no",
        "manufacturer_article_number",
        "manufacturer_name",
        "document_number",
        "quantity",
        "unit",
        "delivery_address",
        "offer_submission_deadline",
        "validity_period",
        "delivery_date",
        "product_component_description",
        "line_item_status",
        "mail_subject",
        "sonumber",
        "customer",
        "customer_name",
        "estimated_sales_value",
        "last_sales_price",
        "estimated_sales_value_type",
        "last_sales_date",
        "currency",
        "plant_Code",
        "global_stock",
        "order_category",
        "fleet_info",
        "captivity_indicator",
        "latest_article_number",
        "considered_quantity",
    }
    schema_sql = """
        CREATE TABLE IF NOT EXISTS __TABLE__ (
            enquiry_line_item_id TEXT PRIMARY KEY,
            enquiry_id TEXT,
            enquiry_name TEXT,
            enquiry_mail_id TEXT NOT NULL,
            alstom_enquiry_no TEXT,
            material_no TEXT,
            manufacturer_article_number TEXT,
            manufacturer_name TEXT,
            document_number TEXT,
            quantity TEXT,
            unit TEXT,
            delivery_address TEXT,
            offer_submission_deadline TEXT,
            validity_period TEXT,
            delivery_date TEXT,
            product_component_description TEXT,
            line_item_status TEXT,
            mail_subject TEXT,
            sonumber TEXT,
            customer TEXT,
            customer_name TEXT,
            estimated_sales_value NUMERIC,
            last_sales_price NUMERIC,
            estimated_sales_value_type TEXT,
            last_sales_date TEXT,
            currency TEXT,
            plant_Code TEXT,
            global_stock NUMERIC,
            order_category TEXT,
            fleet_info TEXT,
            captivity_indicator TEXT,
            latest_article_number TEXT,
            considered_quantity TEXT,
            FOREIGN KEY (enquiry_id) REFERENCES enquiry(Enquiry_id)
        );
    """

    def _normalize_data(self, data: dict[str, Any]) -> dict[str, Any]:
        """Bind global_stock as an exact PostgreSQL INTEGER without truncation."""
        self.validate_input(data)
        payload = dict(data)
        value = payload.get("global_stock")
        if value is None:
            return payload

        message = "global_stock must be a whole number within PostgreSQL INTEGER range"
        if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
            raise ValueError(message)
        try:
            number = Decimal(str(value))
        except InvalidOperation as error:
            raise ValueError(message) from error
        if (
            not number.is_finite()
            or number != number.to_integral_value()
            or not -2147483648 <= number <= 2147483647
        ):
            raise ValueError(message)
        payload["global_stock"] = int(number)
        return payload

    def insert_data(self, data: dict[str, Any]) -> Any:
        return super().insert_data(self._normalize_data(data))

    def update_table(
        self, enquiry_line_item_id: str, data: dict[str, Any]
    ) -> bool:
        if not data:
            raise ValueError("No fields provided for update")

        if "enquiry_line_item_id" in data:
            raise ValueError("enquiry_line_item_id cannot be updated")
        data = self._normalize_data(data)
        assignments = ", ".join(
            f"{_column_identifier(column)} = %s" for column in data
        )
        query = (
            f"UPDATE {self.quoted_table} SET {assignments} "
            "WHERE enquiry_line_item_id = %s"
        )
        cursor = self._execute(
            "update summary row",
            query,
            (*data.values(), enquiry_line_item_id),
        )
        return cursor is not None and _command_count(cursor) > 0

    def delete_by_mail_id_and_status(
        self, enquiry_mail_id: str, line_item_status: str
    ) -> int:
        query = (
            f"DELETE FROM {self.quoted_table} "
            "WHERE enquiry_mail_id = %s AND line_item_status = %s"
        )
        cursor = self._execute(
            "delete summary rows", query, (enquiry_mail_id, line_item_status)
        )
        return _command_count(cursor) if cursor is not None else 0


class TableRead:
    def __init__(self, db_config: Mapping[str, Any]) -> None:
        self.db_config = _normalize_db_config(db_config)

    def read_by_partnumber(
        self, table_name: str, partnumber: str, material_colunn: str
    ) -> dict[str, Any] | None:
        query = (
            f"SELECT * FROM {_quote_identifier(table_name)} "
            f"WHERE {_quote_identifier(material_colunn)} = %s LIMIT 1"
        )
        connection = None
        cursor = None
        try:
            connection = pg8000.dbapi.connect(**self.db_config)
            cursor = connection.cursor()
            cursor.execute(query, (partnumber,))
            row = cursor.fetchone()
            if row is None:
                return None
            if isinstance(row, Mapping):
                return dict(row)
            columns = [description[0] for description in cursor.description]
            return dict(zip(columns, row))
        except Exception:
            logger.exception("Database operation failed: read table row")
            return None
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    logger.exception("Failed to close table-read cursor")
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Failed to close table-read connection")


class AuditLogsTable(_TableAgent):
    table_name = "agent_session_logs"
    allowed_fields = {
        "id",
        "session_id",
        "user_query_request",
        "agent",
        "status",
        "exception_log",
        "timestamp_start",
        "timestamp_end",
        "response_time",
        "db_email_id",
        "outlook_email_id",
        "attachment_name",
        "attachment_type",
        "sub_process",
        "execution_status",
        "tool_name",
        "tool_type",
        "database_operation",
        "table_name",
        "remarks",
    }
    schema_sql = """
        CREATE TABLE __TABLE__ (
            id BIGSERIAL PRIMARY KEY,
            session_id TEXT NOT NULL,
            user_query_request TEXT,
            agent VARCHAR(100) NOT NULL,
            status VARCHAR(20),
            exception_log TEXT,
            timestamp_start TIMESTAMPTZ,
            timestamp_end TIMESTAMPTZ,
            response_time BIGINT,
            db_email_id VARCHAR(255),
            outlook_email_id VARCHAR(255),
            attachment_name VARCHAR(500),
            attachment_type VARCHAR(50),
            sub_process VARCHAR(200),
            execution_status VARCHAR(50),
            tool_name VARCHAR(200),
            tool_type VARCHAR(100),
            database_operation VARCHAR(50),
            table_name VARCHAR(100),
            remarks TEXT
        );
    """
    create_result = True
    insert_result = True

    def bulk_insert(self, data_list: list[dict[str, Any]]) -> bool:
        if not data_list:
            print("No data provided")
            return False

        # Validate all records
        for row in data_list:
            self.validate_input(row)

        columns = list(data_list[0])
        first_row_fields = set(columns)
        if any(set(row) - first_row_fields for row in data_list[1:]):
            raise ValueError(
                "Every bulk-insert field must be present in the first record"
            )
        query = self._insert_query(columns)
        values = [
            tuple(row.get(column) for column in columns) for row in data_list
        ]

        connection = None
        cursor = None
        try:
            connection = self._connect()
            cursor = connection.cursor()
            cursor.executemany(query, values)
            connection.commit()
            return True
        except Exception:
            if connection is not None:
                connection.rollback()
            logger.exception("Database operation failed: bulk insert")
            return False
        finally:
            if cursor is not None:
                cursor.close()
            if connection is not None:
                connection.close()
