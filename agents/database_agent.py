# import asyncio
# import os
# import sys
# import ssl

# sys.path.append(os.path.dirname(os.path.dirname(__file__)))
# from datamodels.data_models import (
#     AuditLogsTable,
#     EmailMetadata,
#     EnquiryAgent,
#     EnquiryLineItemAgent,
#     EnquirySummaryAgent,
# )

# from datamodels.table_registry import TableRegistry
# from utils.db_table_operator import DB_TableAgent
# from service.kv_service import LoadSecrets


# async def main():
#     config = LoadSecrets.load()
#     db_config = {
#         "host": config["HOST"],
#         "database": config["DBNAME"],
#         "user": config["USER"],
#         "password": config["PASSWORD"],
#         "port": config["PORT"],
#     }

#     ssl_context = ssl.create_default_context()
#     pg8000_config = {
#         **db_config,
#         "ssl_context": ssl_context,
#         "timeout": 5,
#     }
#     async_db_config = {
#         **db_config,
#         "ssl": ssl_context,
#         "timeout": 5,
#     }


#     audit_agent = AuditLogsTable(pg8000_config, table_name="agent_session_logs")
#     Enquiry_agent = EnquiryAgent(pg8000_config, table_name="enquiry")
#     Line_item_agent = EnquiryLineItemAgent(pg8000_config, table_name="enquiry_line_item")
#     Summary_agent = EnquirySummaryAgent(pg8000_config, table_name="summary_data")
#     Metadata_agent = EmailMetadata(pg8000_config, table_name="email_metadata")

#     create_tables = [
#         "material",
#         "material_plant",
#         "captivity_indicator",
#         "latest_purchase_order",
#         "last_known_supplier",
#         "sales_orders",
#         "quotations_info",
#         "inventory_stocks",
#         "oem_master",
#         "sales_info_record_history",
#         "purchase_info_record_history",
#         "fleet_master",
#     ]
#     delete_tables = [
#         "material_plant",
#         "captivity_indicator",
#         "latest_purchase_order",
#         "last_known_supplier",
#         "sales_orders",
#         "quotations_info",
#         "inventory_stocks",
#         "oem_master",
#         "sales_info_record_history",
#         "purchase_info_record_history",
#         "fleet_master",
#         "material",
#     ]

#     table_agent = DB_TableAgent(async_db_config)
#     try:
#         for table_name in delete_tables:
#             await table_agent.delete_table(table_name)
#             print(f"{table_name} deleted successfully")

#         audit_agent.delete_table()
#         Metadata_agent.delete_table()
#         Line_item_agent.delete_table()
#         Summary_agent.delete_table()
#         Enquiry_agent.delete_table()
        
#         audit_agent.create_table()
#         Enquiry_agent.create_table()
#         Line_item_agent.create_table()
#         Summary_agent.create_table()
#         Metadata_agent.create_table()
#         # for agent in agents:
#         #     await asyncio.to_thread(agent.delete_table)

#         # for agent in agents:
#         #     result = await asyncio.to_thread(agent.create_table)
#         #     if result is False:
#         #         raise RuntimeError(f"Failed to create table {agent.table_name}")

#         for table_name in create_tables:
#             await table_agent.create_table(
#                 table_name, TableRegistry.get_schema(table_name)
#             )
#             print(f"{table_name} created successfully\n")
#     finally:
#         await table_agent.close()

# if __name__ == "__main__":
#     asyncio.run(main())
