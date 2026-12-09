from datetime import datetime


class AuditCollector:
    def __init__(self, session_id: str):
        self.session_id = session_id
        self.records = []

    def add(
        self,
        agent: str,
        user_query_request: str = None,
        status: str = None,
        exception_log: str = None,
        timestamp_start: datetime = None,
        timestamp_end: datetime = None,
        db_email_id: str = None,
        outlook_email_id: str = None,
        attachment_name: str = None,
        attachment_type: str = None,
        sub_process: str = None,
        execution_status: str = None,
        tool_name: str = None,
        tool_type: str = None,
        database_operation: str = None,
        table_name: str = None,
        remarks: str = None
    ):

        response_time = None

        if timestamp_start and timestamp_end:
            response_time = int(
                (timestamp_end - timestamp_start).total_seconds()
            )

        self.records.append({
            "session_id": self.session_id,
            "user_query_request": user_query_request,
            "agent": agent,
            "status": status,
            "exception_log": exception_log,
            "timestamp_start": timestamp_start,
            "timestamp_end": timestamp_end,
            "response_time": response_time,
            "db_email_id": db_email_id,
            "outlook_email_id": outlook_email_id,
            "attachment_name": attachment_name,
            "attachment_type": attachment_type,
            "sub_process": sub_process,
            "execution_status": execution_status,
            "tool_name": tool_name,
            "tool_type": tool_type,
            "database_operation": database_operation,
            "table_name": table_name,
            "remarks": remarks
        })

    def get_records(self):
        return self.records

    def clear(self):
        self.records.clear()
