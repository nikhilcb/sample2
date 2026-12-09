# table_registry.py

from decimal import Decimal
from pydantic import BaseModel, create_model, field_validator



class TableRegistry:

    TABLES =     {

    "material": {
        "material_id":"TEXT PRIMARY KEY",
        "part_number": "TEXT",
        "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
        "latest_article_number": "TEXT",
        "item_description":"TEXT",	
        "full_part_number":"TEXT",
        "quantity":"INTEGER",
        "prefix":"TEXT",
        "suffix":"TEXT",
        "tc_prefix_exists":"BOOLEAN DEFAULT FALSE",
        "tc_prefix_part_number": "TEXT",
        "suffix_type":"TEXT",
        "material_status_gsi":"TEXT",
        "ready_for_quotation_and_ordering":"TEXT",
        "fleet_count":"INTEGER DEFAULT 0",
        "fleet_source":"TEXT",
        "source_job_id": "TEXT",
        "created_at":"TEXT",
        "updated_at": "TEXT",
    },

    "material_plant": {
        "material_plant_no": "BIGSERIAL PRIMARY KEY",
        #"material_id": "BIGINT NOT NULL REFERENCES material(material_id)",
        "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
        "part_number": "TEXT",
        "plant_code": "TEXT",
        "material_plant_status":"TEXT",
        "customs_code":"TEXT",
        "follow_up_material": "TEXT"
    },


    "captivity_indicator": {
            "capt_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            "salesorg": "TEXT",
            "distributionchannel": "TEXT",
            "material1": "TEXT",
            "material2": "TEXT",
            "material3": "TEXT",
            "material4": "TEXT",
            "material5": "TEXT",
            "vmsta": "TEXT",
            "captivitylevel": "TEXT"
                },

    "latest_purchase_order": {
            "lp_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            "ponumber": "TEXT",
            "podate": "TEXT",
            "po_quantity": "NUMERIC",
            "netvalue": "NUMERIC",
            "currency": "TEXT",
            "source": "TEXT"
                },


    "last_known_supplier": {
        "supplier_id": "BIGSERIAL PRIMARY KEY",
	    "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
        "supplier_code":"TEXT",
        "supplier_name":"TEXT",
	    "source_po":"TEXT", 
	    "source_podate": "TEXT",
	    "supplier_status": "TEXT",
	    "supplier_maturity":"TEXT"
    },

    "sales_orders":  {
            "so_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            "sonumber": "TEXT",
            "sodate": "TEXT",
            "customer": "TEXT",
            "customer_name": "TEXT",
            "so_quantity": "NUMERIC",
            "netvalue": "NUMERIC",
            "order_net_value": "NUMERIC", 
            "sale_unit_price": "NUMERIC",
            "currency": "TEXT",
            "source": "TEXT"
            },


    "quotations_info":  {
            "qo_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "vendor": "TEXT",
            "priceperunit": "NUMERIC",
            "qo_quantity": "NUMERIC",
            "netordervalue": "NUMERIC",
            "quotation_unit_price": "NUMERIC",
            "currency": "TEXT",
            "validfrom": "TEXT",
            "validuntil": "TEXT",
            "source": "TEXT"
            },

    "inventory_stocks": {
            "inv_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            "enquiry_material_count": "TEXT",
            "stocktype": "TEXT",
            "plantcode": "TEXT",
            "globalstock": "NUMERIC",
            "valuedstock": "NUMERIC",
            "unitaryprice": "NUMERIC",
            "meanprice": "NUMERIC",
            "priceunit": "INTEGER",
            "currency": "TEXT",
            "currencyname": "TEXT",
            "currencyineuro": "NUMERIC",
            "pspnumber": "TEXT"
                },


    "oem_master": {
            "oem_id": "BIGSERIAL PRIMARY KEY",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "mail_id": "TEXT",
            "part_number": "TEXT",
            #"manufacturer_part_number":"TEXT",
            "manufacturer_code": "TEXT",
            "manufacturer_name": "TEXT",
            "latest_article_number":"TEXT",
            "pdmtc_confirmed_fields": "TEXT",
            "duns": "TEXT"
            },  
                
    "fleet_master":  {
            "fleet_id": "BIGSERIAL PRIMARY KEY",
            "part_number": "TEXT",
            "fleetname": "TEXT",
            "fleetcode": "TEXT",
            "position": "TEXT",
            "sources": "TEXT"
            },
    # "last_known_supplier":  {
    #         "sp_id": "BIGSERIAL PRIMARY KEY",
    #         "material_id": "BIGINT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
    #         "part_number": "TEXT",
    #         "suppliername": "TEXT",
    #         "suppliercode": "TEXT",
    #         "sourcepo": "TEXT",
    #         "sourcepodate": "TEXT"
    #             },
    "sales_info_record_history":  {
            "sale_info_id": "BIGSERIAL PRIMARY KEY",
            "enquiry_line_item_id": "TEXT NOT NULL REFERENCES enquiry_line_item(enquiry_line_item_id) ON DELETE CASCADE",
            "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
            "part_number": "TEXT",
            "customer": "TEXT",
            "customername": "TEXT",
            "lastsalesprice": "NUMERIC",
            "lastsalesvalue": "NUMERIC",
            "lastsalesquantity": "NUMERIC",
            "currency": "TEXT",
            "lastsalesdate": "TEXT",
            "sirquantity": "NUMERIC",
            "year": "TEXT",
            },

    "purchase_info_record_history": {
        "pir_history_id": "BIGSERIAL PRIMARY KEY",
        "material_id": "TEXT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
        "po_number":"TEXT",
        "supplier_code":"TEXT",
        "supplier_name":"TEXT",
        "source_po": "TEXT",
        "po_date": "TEXT",
        "po_quantity": "INTEGER",
        "pir_valid":"TEXT",
        "last_known_purchase_price": "NUMERIC",
        "currency_name": "TEXT",
        "net_value": "NUMERIC", 
        "valid_from": "TEXT",
        "valid_until": "TEXT",
        "source": "TEXT",
        "record_type": "TEXT"    ## add default value = "PIR"
        },

    # "material_fleet": {
    #     "material_fleet_id": "BIGSERIAL PRIMARY KEY",
    #     "mail_id": "TEXT",
    #     "material_id":"BIGINT NOT NULL REFERENCES material(material_id) ON DELETE CASCADE",
    #     "fleet_id":"BIGINT NOT NULL REFERENCES fleet_master(fleet_id) ON DELETE CASCADE",
    #     "fleetcount": "INTEGER"
    #     }
    }



    TYPE_MAPPING = {
        "TEXT": str,
        "VARCHAR": str,
        "CHAR": str,
        "INT": int,
        "INTEGER": int,
        "BIGINT": int,
        "NUMERIC": Decimal,
        "FLOAT": float,
        "DOUBLE": float,
        "BOOLEAN": bool
    }

    @classmethod
    def get_schema(cls, table_name: str) -> dict:
        return cls.TABLES[table_name]

    @classmethod
    def get_model(cls, table_name: str):

        schema = cls.TABLES[table_name]

        fields = {}

        for column, datatype in schema.items():

            datatype = datatype.upper()

            # Skip auto-generated columns
            if "SERIAL" in datatype:
                continue

            python_type = str

            for db_type, py_type in cls.TYPE_MAPPING.items():
                if db_type in datatype:
                    python_type = py_type
                    break

            if python_type is str:
                default = ""
            elif python_type is bool:
                default = False
            elif python_type is Decimal:
                default = Decimal("0")
            else:
                default = 0

            fields[column] = (python_type, default)

        return create_model(
            f"{table_name.title().replace('_', '')}Model",
            __base__=DynamicBaseModel,
            **fields
        )

    @classmethod
    def get_all_tables(cls):
        return cls.TABLES

# class DynamicBaseModel(BaseModel):
#     """
#     Base model used by all auto-generated models.
#     Converts None -> "" for string fields.
#     """

#     @field_validator("*", mode="before")
#     @classmethod
#     def replace_none_for_string_fields(cls, value, info):

#         field = cls.model_fields.get(info.field_name)

#         if (
#             value is None
#             and field
#             and field.annotation is str
#         ):
#             return ""

#         return value

class DynamicBaseModel(BaseModel):

    @field_validator("*", mode="before")
    @classmethod
    def fix_invalid_values(cls, value, info):

        field = cls.model_fields.get(info.field_name)

        if not field:
            return value

        field_type = field.annotation

        try:
            if field_type is Decimal:
                return Decimal(value)

            if field_type is int:
                return int(value)

            if field_type is float:
                return float(value)

            if field_type is str:
                return "" if value is None else str(value)

            return value

        except Exception:

            if field_type is str:
                return ""

            if field_type is Decimal:
                return Decimal("0")

            if field_type is int:
                return 0

            if field_type is float:
                return 0.0

            return value