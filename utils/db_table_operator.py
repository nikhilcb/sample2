import asyncio
import logging
import pg8000.dbapi as pg8000
import re


class DB_TableAgent:

    IDENTIFIER_PATTERN = re.compile(
        r"^[A-Za-z_][A-Za-z0-9_]*$"
    )

    def __init__(self, db_config: dict):
        self.db_config = db_config

    def _get_connection(self):
        return pg8000.connect(
            host=self.db_config["host"],
            port=self.db_config.get("port", 5432),
            user=self.db_config["user"],
            password=self.db_config["password"],
            database=self.db_config["database"],
        )

    def _validate_identifier(self, identifier: str) -> str:
        """
        Validate SQL identifiers (table names/column names)
        to prevent SQL injection.
        """

        if not identifier:
            raise ValueError("Empty identifier")

        if not self.IDENTIFIER_PATTERN.fullmatch(identifier):
            raise ValueError(
                f"Invalid SQL identifier: {identifier}"
            )

        return f'"{identifier}"'

    async def create_table(
        self,
        table_name: str,
        schema: dict,
    ):
        await asyncio.to_thread(
            self._create_table_sync,
            table_name,
            schema,
        )

    def _create_table_sync(
        self,
        table_name: str,
        schema: dict,
    ):
        quoted_table = self._validate_identifier(
            table_name
        )

        columns = []

        for col, dtype in schema.items():
            quoted_col = self._validate_identifier(col)

            columns.append(
                f"{quoted_col} {dtype}"
            )

        query = f"""
        CREATE TABLE IF NOT EXISTS {quoted_table}
        (
            {", ".join(columns)}
        )
        """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()

            cursor.execute(query)

            conn.commit()

            logging.info(
                "Table '%s' created or already exists",
                table_name,
            )

        finally:
            conn.close()

    async def delete_table(
        self,
        table_name: str,
    ):
        await asyncio.to_thread(
            self._delete_table_sync,
            table_name,
        )

    def _delete_table_sync(
        self,
        table_name: str,
    ):
        quoted_table = self._validate_identifier(
            table_name
        )

        query = (
            f"DROP TABLE IF EXISTS {quoted_table}"
        )

        conn = self._get_connection()

        try:
            cursor = conn.cursor()

            cursor.execute(query)

            conn.commit()

            logging.info(
                "Table '%s' deleted",
                table_name,
            )

        finally:
            conn.close()

    async def display_data(
        self,
        table_name: str,
        limit: int = 100,
    ):
        return await asyncio.to_thread(
            self._display_data_sync,
            table_name,
            limit,
        )

    def _display_data_sync(
        self,
        table_name: str,
        limit: int,
    ):
        quoted_table = self._validate_identifier(
            table_name
        )

        query = f"""
        SELECT *
        FROM {quoted_table}
        LIMIT %s
        """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()

            cursor.execute(
                query,
                (limit,),
            )

            columns = [
                desc[0]
                for desc in cursor.description
            ]

            rows = cursor.fetchall()

            return [
                dict(zip(columns, row))
                for row in rows
            ]

        finally:
            conn.close()

    async def insert_bulk(
        self,
        data_list: list,
        partnumber: str,
        allowed_fields,
        schema,
        model,
        table_name,
    ):
        return await asyncio.to_thread(
            self._insert_bulk_sync,
            data_list,
            partnumber,
            allowed_fields,
            schema,
            model,
            table_name,
        )

    def _insert_bulk_sync(
        self,
        data_list: list,
        partnumber: str,
        allowed_fields,
        schema,
        model,
        table_name,
    ):
        if not data_list:
            logging.warning(
                "No data received for bulk insert"
            )
            return 0

        quoted_table = self._validate_identifier(
            table_name
        )

        columns = list(allowed_fields)

        values = []
        insert_columns = []
        conflict_column = None

        for col in columns:

            self._validate_identifier(col)

            column_schema = schema.get(
                col,
                "",
            ).upper()

            if "PRIMARY KEY" in column_schema:
                conflict_column = col

            if "SERIAL" not in column_schema:
                insert_columns.append(col)

        for raw_data in data_list:

            validated = (
                model(**raw_data)
                .model_dump()
            )

            row = []

            for col in insert_columns:

                val = validated.get(col)

                if val is None:

                    dtype = (
                        schema.get(
                            col,
                            "",
                        ).upper()
                    )

                    if (
                        "NUMERIC" in dtype
                        or "INT" in dtype
                    ):
                        val = None
                    else:
                        val = ""

                row.append(val)

            values.append(tuple(row))

        quoted_columns = [
            self._validate_identifier(col)
            for col in insert_columns
        ]

        placeholders = ", ".join(
            ["%s"] * len(insert_columns)
        )

        query = f"""
        INSERT INTO {quoted_table}
        (
            {", ".join(quoted_columns)}
        )
        VALUES
        (
            {placeholders}
        )
        """

        if conflict_column:

            query += f"""
            ON CONFLICT (
                {self._validate_identifier(conflict_column)}
            )
            DO NOTHING
            """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()

            cursor.executemany(
                query,
                values,
            )

            conn.commit()

            logging.info(
                "%s | Inserted %s rows into %s",
                partnumber,
                len(values),
                table_name,
            )

            return len(values)

        finally:
            conn.close()

    async def close(self):
        """
        Maintained for compatibility.
        """
        pass