
## last changed : 18 September 2026
import os
import logging
import asyncio
import random
import json
import re
import traceback
from datetime import datetime, UTC
from datamodels.table_registry import TableRegistry
from datamodels.data_models import EnquirySummaryAgent
from datamodels.data_models import EnquiryAgent
from datamodels.data_models import EnquiryLineItemAgent

from utils.db_table_operator import DB_TableAgent

from datamodels.data_models import TableRead
from dotenv import load_dotenv
import ssl
import uuid



# ✅ Logging setup
# LOG_DIR = "logs"
# os.makedirs(LOG_DIR, exist_ok=True)

# logging.basicConfig(
#     filename=os.path.join(LOG_DIR, "app.log"),
#     level=logging.INFO,
#     format="%(asctime)s | %(levelname)s | %(message)s"
# )

LOGGER = logging.getLogger(__name__)



from service.kv_service import LoadSecrets
config = LoadSecrets.load()

db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

ASYNC_DB_CONFIG = db_config.copy()
ASYNC_DB_CONFIG.pop("sslmode", None)
ASYNC_DB_CONFIG.pop("connect_timeout", None)
ASYNC_DB_CONFIG.update({
"ssl": ssl.create_default_context(),
"timeout": 5
})


Summary_agent = EnquirySummaryAgent(db_config)
Enquiry_agent = EnquiryAgent(db_config)
EnquiryLineItem_agent = EnquiryLineItemAgent(db_config)

table_read = TableRead(db_config= db_config)



def quantity_convertion(text):
    text = text.strip()
    try:
        if text.count(".") == 1 and text.count(",") == 1:
            text = text.replace(".", "")
            text = text.replace(",", ".")
            return text
        elif text.count(",") == 1 and re.fullmatch(r"\d+,\d+", text):
            return text.replace(",", ".")

        elif text.count(".") == 1:
            left, right = text.split(".")
            if left.isdigit() and right.isdigit() and set(right) == {"0"}:
                #return left + right
                return left 
        else:
            numbers = list(map(int, re.findall(r'\d+', text)))
            if numbers:
                numbers = [int(num) for num in numbers]
                return str(max(numbers))

        return text
    except exception as e:
        return text


def update_quantity(quantity):
    enquiry_count = 0
    try:
        if quantity:
            new_quantity = str(quantity_convertion(quantity))
            enquiry_count = int(new_quantity) if '.' not in new_quantity else float(new_quantity)
    except :
        enquiry_count = 0
    
    return enquiry_count


def sort_dict_list_by_date(data, date_field):
    """
    Sort a list of dictionaries by the specified date field in descending order.
    Invalid, missing, or non-date values are placed at the end.

    Args:
        data (list): List of dictionaries
        date_field (str): Name of the date field (e.g. "sodate")

    Returns:
        list: Sorted list of dictionaries
    """

    def is_valid_date(value):
        try:
            datetime.strptime(str(value), "%Y-%m-%d")
            return True
        except (ValueError, TypeError):
            return False

    valid_records = [item for item in data if is_valid_date(item.get(date_field))]
    invalid_records = [item for item in data if not is_valid_date(item.get(date_field))]

    valid_records.sort(
        key=lambda x: datetime.strptime(x[date_field], "%Y-%m-%d"),
        reverse=True
    )

    #return valid_records + invalid_records
    return valid_records 


def sort_valid_dates_data(data,data_field):

    def is_valid_date(date_str):
        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d")

            # Treat these as invalid / open-ended dates
            if date_str == "0000-00-00" or dt.year == 9999:
                return False

            return True
        except (ValueError, TypeError):
            return False

    valid_records = [
        item for item in data
        if is_valid_date(item.get(data_field))
    ]

    invalid_records = [
        item for item in data
        if not is_valid_date(item.get(data_field))
    ]

    valid_records.sort(
        key=lambda x: datetime.strptime(x[data_field], "%Y-%m-%d"),
        reverse=True
    )

    #return valid_records + invalid_records
    return valid_records 


def sort_by_validuntil(data):
    """
    Sort by validuntil in descending order.
    Invalid dates (e.g. '0000-00-00', None, invalid format)
    are placed at the end.
    """

    def is_valid_date(date_str):
        try:
            datetime.strptime(date_str, "%Y-%m-%d")
            return date_str != "0000-00-00"
        except (ValueError, TypeError):
            return False

    valid_records = [
        item for item in data
        if is_valid_date(item.get("validuntil"))
    ]

    invalid_records = [
        item for item in data
        if not is_valid_date(item.get("validuntil"))
    ]

    valid_records.sort(
        key=lambda x: datetime.strptime(x["validuntil"], "%Y-%m-%d"),
        reverse=True
    )

    #return valid_records + invalid_records
    return valid_records 

# ✅ CORE PROCESS FUNCTION

async def filter_material_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_datas= {}
        stock_datas['material_id'] = material_id
        stock_datas['mail_id'] = mail_id
        stock_datas['part_number'] = partnumber
        stock_datas['enquiry_line_item_id'] = enquiry_line_item_id
        stock_datas['latest_article_number'] = data.get('oemnumber',{}).get('latestarticlenumber',"")
        stock_datas["item_description"] = data.get('description',"")
        stock_datas['quantity'] = enquiry_count

        materialstatusgsi = data.get('materialstatusgsi',{})
        if materialstatusgsi:
            stock_datas['material_status_gsi'] = materialstatusgsi.get('status',"")
            stock_datas['ready_for_quotation_and_ordering'] = materialstatusgsi.get('readyforquotationandordering',"")
        
        stock_datas['fleet_count'] = data.get('fleetinformation',{}).get('fleetcount',0)
        stock_datas['fleet_source'] = data.get('fleetinformation',{}).get('source',"")
        stock_datas['source_job_id'] = ""
        stock_datas['created_at'] = str(datetime.now(UTC).strftime("%d_%m_%Y_%H_%M_%S"))     
        stock_datas['updated_at'] = ""
        
        partnumberstructure_dict = data.get('partnumberstructure',{})
        if partnumberstructure_dict:
            stock_datas['full_part_number'] = partnumberstructure_dict.get('fullpartnumber',"")
            stock_datas['suffix'] = partnumberstructure_dict.get('suffix',"")
            stock_datas['prefix'] = partnumberstructure_dict.get('prefix',"")
            stock_datas['tc_prefix_exists'] = partnumberstructure_dict.get('tcprefixexists',"")
            stock_datas['tc_prefix_part_number'] = partnumberstructure_dict.get('tcprefixpartnumber',"")
            stock_datas['suffix_type'] = partnumberstructure_dict.get('suffixtype',"")

        all_db_data.append(stock_datas)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for material Table in marklogic api, inserting default value in material Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} material data inserting in material Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_material_plant_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)
    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_datas= data.get('materialplantstatus',[])
        for stock_data in stock_datas:
            temp_dict = {}
            temp_dict['material_id'] = material_id
            temp_dict['part_number'] = partnumber
            temp_dict['plant_code'] = stock_data.get('plantcode',"")
            temp_dict['material_plant_status'] = stock_data.get('status',"")
            temp_dict['customs_code'] = stock_data.get('customscode',"")
            temp_dict["follow_up_material"] = stock_data.get('followupmaterial',"")

            all_db_data.append(temp_dict)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for material_plant in marklogic api, inserting default value in material_plant Table "
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} material_plant data inserting in material_plant Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg


async def filter_sales_order_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        salesorders = data.get('customerquotepurchasinginfo', {}).get('salesorders',[])
        salesorders = [item for item in salesorders if "alstom" not in str(item.get("customername","")).lower()]
        salesorders = [item for item in salesorders if float(item.get('netvalue',0)) >1]
        #LOGGER.info(f"For Partnumber: {partnumber} | {len(salesorders)} Valid Sales Orders data present in marklogic api")
        stock_datas = sort_dict_list_by_date(salesorders,"sodate") if salesorders else []
        for stock_data in stock_datas:
            #print(f"\n\n----{stock_data =}")
            #stock_data['id'] = f"{partnumber}_{stock_data.get('sonumber',"")}"
            temp_dict= {}
            temp_dict['mail_id'] = mail_id
            temp_dict['material_id'] = material_id
            temp_dict['enquiry_line_item_id'] = enquiry_line_item_id
            temp_dict['part_number'] = partnumber
            temp_dict['sonumber'] = stock_data.get("sonumber","")
            temp_dict['sodate'] =  stock_data.get("sodate","")
            temp_dict['customer'] = stock_data.get("customer","")
            temp_dict['customer_name'] = stock_data.get("customername","")
            temp_dict['so_quantity'] = stock_data.get("quantity",0)
            temp_dict['netvalue'] = stock_data.get("netvalue",0)
            temp_dict['order_net_value'] = stock_data.get("ordernetvalue",0)
            temp_dict['sale_unit_price'] = stock_data.get("saleunitprice",0)
            temp_dict['currency'] = stock_data.get("currency","")
            temp_dict['source'] = stock_data.get("source","")

            if stock_data.get("quantity",0):
                temp_dict['sale_unit_price'] = stock_data.get("netvalue",0)/stock_data.get('quantity',1)

            all_db_data.append(temp_dict)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for Sales Orders in marklogic api, inserting default value in sales_orders Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} Sales Orders data inserting in sales_orders Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg


async def filter_quotations_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        quotations_data = data.get('customerquotepurchasinginfo', {}).get('quotations',[])
        # stock_datas = [item for item in stock_datas if item.get('netordervalue',0) ]
        # stock_datas = [item for item in stock_datas if float(item.get('netordervalue',0)) >1]
        stock_datas = []
        for item in quotations_data:
            try: 
                if float(item.get('netordervalue',0)) >1:
                    stock_datas.append(item)
            except:
                continue

        #LOGGER.info(f"For Partnumber: {partnumber} | {len(stock_datas)} Quotations data present in marklogic api")
        for stock_data in stock_datas:
            #print(f"\n\n----{stock_data =}")
            #stock_data['id'] = f"{partnumber}_{stock_data.get('sonumber',"")}"
            stock_data['mail_id'] = mail_id
            stock_data['part_number'] = partnumber
            stock_data['enquiry_line_item_id'] = enquiry_line_item_id
            stock_data['material_id'] = material_id
            quotation_unit_price= 0
            try:
                quantity = float(stock_data.get('quantity', 0))
                priceperunit = float(stock_data.get('priceperunit', 0))
                netordervalue = float(stock_data.get('netordervalue', 0))
                if quantity and priceperunit and netordervalue:
                    quotation_unit_price = netordervalue/(quantity*priceperunit)
            except:
                LOGGER.error(f"For Partnumber: {partnumber} | Error in calculating quotation_unit_price inside filter_quotations_data function")
                quotation_unit_price = 0
            stock_data['quotation_unit_price'] = quotation_unit_price
            stock_data['qo_quantity'] = stock_data.get('quantity',0)
            all_db_data.append(stock_data)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for Quotations in marklogic api, inserting default value in quotations_info Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} Quotations data inserting in quotations_info Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg


async def filter_captivity_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'part_number': partnumber, 'mail_id':mail_id,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_datas = data.get('captivityindicator', [])
        #LOGGER.info(f"For Partnumber: {partnumber} | {len(stock_datas)} captivityindicator data present in marklogic api")
        for stock_data in stock_datas:
            temp_dict = {}
            temp_dict['material_id'] = material_id
            temp_dict['enquiry_line_item_id'] = enquiry_line_item_id
            temp_dict['mail_id'] = mail_id
            temp_dict['part_number'] = partnumber
            temp_dict['salesorg'] = stock_data.get("salesorg","")
            temp_dict['distributionchannel'] = stock_data.get("distributionchannel","")
            temp_dict['material1'] = stock_data.get("material1","")
            temp_dict['material2'] = stock_data.get("material2","")
            temp_dict['material3'] = stock_data.get("material3","")
            temp_dict['material4'] = stock_data.get("material4","")
            temp_dict['material5'] = stock_data.get("material5","")
            temp_dict['vmsta'] = stock_data.get("vmsta","")
            temp_dict['captivitylevel'] = stock_data.get("captivitylevel","")

            all_db_data.append(temp_dict)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for captivityindicator in marklogic api, inserting default value in captivity_indicator Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} captivityindicator data inserting in captivity_indicator Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_inventory_stocks_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_datas = data.get('stockavailability', [])
        stock_datas = [item for item in stock_datas if float(item.get('globalstock',0)) >=1]
        #print(len(stock_datas))
        #LOGGER.info(f"For Partnumber: {partnumber} | {len(stock_datas)} stockavailability data present in marklogic api")
        for stock_data in stock_datas:
            plantCode = stock_data.get('plantcode')

            if plantCode:
                #print(f"#######------------{stock_data =}")
                #stock_data['id'] = f"{partnumber}__{str(random.randint(100000,999999))}"
                #stock_data['id'] = str(datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:22])
                stock_data['mail_id'] = mail_id
                stock_data['part_number'] = partnumber
                stock_data['enquiry_material_count'] = str(enquiry_count)
                stock_data['enquiry_line_item_id'] = enquiry_line_item_id
                stock_data['material_id'] = material_id


                # try:
                #     mean_price = float(stock_data.get('meanprice', 0))
                #     priceUnit = float(stock_data.get('priceUnit', 1))

                #     enquiry_material_value = (float(enquiry_count)*mean_price)/ priceUnit
                # except:
                #     msg = f"{partnumber} | Error in calculating enquiry_material_value"
                #     enquiry_material_value = 0
                #     logging.warning(msg)
                #     pass
                # stock_data['enquiry_material_value'] = enquiry_material_value

                all_db_data.append(stock_data)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for stockavailability in marklogic api, inserting default value in inventory_stocks Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} stockavailability data inserting in inventory_stocks Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_latestpurchaseorder_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_data = data.get('customerquotepurchasinginfo', {}).get('latestpurchaseorder',{})
        if stock_data:
            count = 1
        else:
            count = 0
        #LOGGER.info(f"For Partnumber: {partnumber} | {count} latestpurchaseorder data present in marklogic api")
        temp_dict= {}
        temp_dict['part_number'] = partnumber
        temp_dict['enquiry_line_item_id'] = enquiry_line_item_id
        temp_dict['material_id'] = material_id
        temp_dict['mail_id'] = mail_id
        temp_dict['ponumber'] = stock_data.get("ponumber","")
        temp_dict['podate'] = stock_data.get("podate","")
        temp_dict['po_quantity'] = stock_data.get("quantity",0)
        temp_dict['netvalue'] = stock_data.get("netvalue",0)
        temp_dict['currency'] = stock_data.get("currency","")
        temp_dict['source'] = stock_data.get("source","")

        all_db_data.append(temp_dict)
 
    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for latestpurchaseorder in marklogic api, inserting default value in latest_purchase_order Table"

        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} latestpurchaseorder data inserting in latest_purchase_order Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_oemnumber_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)
    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_datas = data.get('oemnumber', {}).get('manufacturerpartnumber',[])
        #LOGGER.info(f"For Partnumber: {partnumber} | {len(stock_datas)} oem number data present in marklogic api")
        for stock_data in stock_datas:
            temp_dict = {}
            temp_dict['material_id'] = material_id
            temp_dict['mail_id'] = mail_id
            temp_dict['part_number'] = partnumber
            temp_dict['latest_article_number'] = data.get('oemnumber', {}).get('latestarticlenumber',"")
            temp_dict['pdmtc_confirmed_fields'] = data.get('oemnumber', {}).get('pdmtcconfirmedfields',"")
            temp_dict['manufacturer_code'] = stock_data.get('manufacturercode', "")
            temp_dict['manufacturer_name'] = stock_data.get('manufacturername', "")
            temp_dict['duns'] = stock_data.get('duns', "")

            all_db_data.append(temp_dict)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for oem number in marklogic api, inserting default value in oem_master Table"
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} oem number data inserting in oem_master Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_fleet_master_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)
    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}


    if data:
        stock_datas = data.get('fleetinformation', {}).get('fleets',[])
        #LOGGER.info(f"For Partnumber: {partnumber} | {len(stock_datas)} fleetinformation data present in marklogic api")
        for stock_data in stock_datas:
            temp_dict = {}
            #print(f"\n\n----{stock_data =}")
            #stock_data['id'] = f"{partnumber}_{stock_data.get('sonumber',"")}"
            #stock_data['mail_id'] = mail_id
            temp_dict['part_number'] = partnumber
            temp_dict['fleetname'] = stock_data.get('description',"")
            temp_dict['fleetcode'] = stock_data.get('material',"") 
            temp_dict['sources'] = data.get('fleetinformation', {}).get('source',"")
            all_db_data.append(temp_dict)

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for fleetinformation in marklogic api, inserting default value in fleet_master Table"
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} fleetinformation data inserting in fleet_master Table"


    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_last_known_supplier_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)
    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        stock_data = data.get('lastknownsupplier', {})
        if stock_data:
            count = 1
        else:
            count = 0
        #LOGGER.info(f"For Partnumber: {partnumber} | {count} last_known_supplier data present in marklogic api")
        temp_dict = {}
        temp_dict['material_id'] = material_id
        temp_dict['supplier_code'] = stock_data.get('suppliercode', "")
        temp_dict['supplier_name'] = stock_data.get('suppliername', "")
        temp_dict['source_po'] = stock_data.get('sourcepo', "")
        temp_dict['source_podate'] = stock_data.get('sourcepodate', "")
        temp_dict['supplier_status'] = "Active"
        temp_dict['supplier_maturity'] = data.get('suppliermaturity', {}).get('maturity',"")

        all_db_data.append(temp_dict)


    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for last_known_supplier in marklogic api, inserting default value in last_known_supplier Table"
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} last_known_supplier data inserting in last_known_supplier Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg

async def filter_sales_info_record_data(marklogic_data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)
    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,
                'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if marklogic_data:
        salesinfo_record = marklogic_data.get('salesinforecord', [])
        salesinfo_record = [item for item in salesinfo_record if "alstom" not in str(item.get("customername","")).lower()]
        sales_info_data = sort_dict_list_by_date(salesinfo_record,"lastsalesdate") if salesinfo_record else []

        if sales_info_data:
            count = 1
        else:
            count = 0
        #LOGGER.info(f"For Partnumber: {partnumber} | {count} sales_info_record data present in marklogic api")

        for sale_data in sales_info_data:
            for data in sale_data.get('historicalsales',[]):
                info_dict = {}
                info_dict['enquiry_line_item_id'] = enquiry_line_item_id
                info_dict['material_id'] = material_id
                info_dict['part_number'] = partnumber
                info_dict['mail_id'] = mail_id
                info_dict['customer'] = sale_data.get('customer',"")
                info_dict['customername'] = sale_data.get('customername',"")
                info_dict['lastsalesprice'] = sale_data.get('lastsalesprice',0)
                info_dict['lastsalesvalue'] = sale_data.get('lastsalesvalue',0)
                info_dict['lastsalesquantity'] = sale_data.get('lastsalesquantity',0)
                info_dict['lastsalesdate'] = sale_data.get('lastsalesdate',"")
                info_dict['currency'] = sale_data.get('currency',"")
                info_dict['sirquantity'] = data.get('quantity',"")
                info_dict['year'] = data.get('year',"")

                all_db_data.append(info_dict)


    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for sales_info_record in marklogic api, inserting default value in sales_info_record_history Table"
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} sales_info_record data inserting in sales_info_record_history Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg


async def filter_purchase_info_record_history_data(data, partnumber,mail_id,enquiry_count,enquiry_line_item_id,material_id):

    all_db_data = []
    partnumber = str(partnumber)

    default_stock_data = {'mail_id': mail_id,'part_number': partnumber,'enquiry_line_item_id':enquiry_line_item_id,'material_id':material_id}

    if data:
        temp_dict= {}
        temp_dict['material_id'] = material_id
        temp_dict['supplier_code'] = data.get("lastknownsupplier",{}).get('suppliercode',"")
        temp_dict['supplier_name'] = data.get("lastknownsupplier",{}).get('suppliername',"")
        temp_dict['source_po'] = data.get("lastknownsupplier",{}).get('sourcepo',"")
        temp_dict['po_date'] = data.get("lastknownsupplier",{}).get('sourcepodate',"")
        temp_dict['pir_valid'] = data.get("purchaseinforecord","").get('pirvalid',"") #
        temp_dict['last_known_purchase_price'] = data.get("purchaseinforecord",{}).get('lastknownpurchaseprice',"")

        temp_dict['po_number'] = data.get("customerquotepurchasinginfo",{}).get("latestpurchaseorder",{}).get('ponumber',"")
        temp_dict['currency_name'] = data.get("customerquotepurchasinginfo",{}).get("latestpurchaseorder",{}).get('currency',"")
        temp_dict['po_quantity'] = data.get("customerquotepurchasinginfo",{}).get("latestpurchaseorder",{}).get('quantity',0)
        temp_dict['net_value'] = data.get("customerquotepurchasinginfo",{}).get("latestpurchaseorder",{}).get('netvalue',0)
        temp_dict['valid_from'] = ""
        temp_dict['valid_until'] = ""
        temp_dict['source'] = data.get("customerquotepurchasinginfo",{}).get("latestpurchaseorder",{}).get('source',"")
        temp_dict['record_type'] = "PIR"

        all_db_data.append(temp_dict)
                

    if not all_db_data:
        msg = f"For Partnumber: {partnumber} | No information present for purchase_info_record in marklogic api, inserting default value in purchase_info_record_history Table"
        all_db_data = [default_stock_data]
    else:
        msg = f"For Partnumber: {partnumber} | {len(all_db_data)} purchase_info_record data inserting in purchase_info_record_history Table"

    #print(f"\n {all_db_data = }")
    return all_db_data,msg


table_extractors = {
    "material": filter_material_data,
    "material_plant": filter_material_plant_data,
    "captivity_indicator": filter_captivity_data,
    "latest_purchase_order": filter_latestpurchaseorder_data,
    "last_known_supplier" : filter_last_known_supplier_data,
    "sales_orders": filter_sales_order_data,
    "quotations_info" : filter_quotations_data,
    "inventory_stocks": filter_inventory_stocks_data,
    "oem_master" : filter_oemnumber_data,
    "fleet_master" : filter_fleet_master_data,
    "sales_info_record_history" : filter_sales_info_record_data,
    "purchase_info_record_history": filter_purchase_info_record_history_data
        
    }

async def insert_data_in_all_db_tables(marklogic_data,part_num,mail_id,enquiry_count,enquiry_line_item_id,material_id,db_agent):

    final_status = "Sucess"
    enquiry_line_item_status = "TC"
    try:
        summary_addition = {"estimated_sales_value": 0,"last_sales_price": 0, "estimated_sales_value_type":"","last_sales_date":"", 
        "currency":"","plant_Code":"","global_stock":0,"order_category":"Low","fleet_info":"","captivity_indicator":"",
        "customer_name":"","customer":"","sonumber":"","latest_article_number": "","considered_quantity": enquiry_count}

        supplier_maturity_value = ""

        # ### Update Fleetinfo from Tessy excel file uploaded in db
        # tessy_data_2 = table_read.read_by_partnumber("fleet_information_tessy_2",part_num,"MATNR")
        # #print(f"2 {tessy_data_2 =}")
        # fleet_info = ""
        # if tessy_data_2:
        #     #summary_addition['fleet_info'] = tessy_data.get('MAKTX_EN',"") 
        #     fleet_info = tessy_data_2.get('SL2_MSP1',"") 
        #     if fleet_info:
        #         summary_addition['fleet_info'] = fleet_info
            
        # if not fleet_info:
        #     tessy_data_1 = table_read.read_by_partnumber("fleet_information_tessy_1",part_num,"ID")
        #     #print(f"1 {tessy_data_1 =}")
        #     if tessy_data_1:
        #         fleet_info = tessy_data_1.get('AU_KW1',"")
        #         if fleet_info:
        #             summary_addition['fleet_info'] = fleet_info
                
        for table_name, extract_func in table_extractors.items():
            try:
                all_db_data, msg = await extract_func(marklogic_data,part_num,mail_id,enquiry_count,enquiry_line_item_id,material_id)
                LOGGER.info(msg)
                ##print(f"\n--------------------------{table_name =}--------------\n{all_db_data[:4]=}")
                
                ## ignore data inserting in fleet_master table
                if table_name not in ["fleet_master"]:

                    schema = TableRegistry.get_schema(table_name)
                    Validater_Pydantic_Model = TableRegistry.get_model(table_name)
                    allowed_fields = set(schema.keys())

                    inserted_count = await db_agent.insert_bulk(all_db_data,part_num,allowed_fields,
                            schema,Validater_Pydantic_Model,table_name)
                    LOGGER.info(f"For Partnumber : {part_num} | {inserted_count} records inserted sucessfully in {table_name}")


                if table_name== "fleet_master":
                    fleet_code_from_api = []
                    if all_db_data:
                        #print(all_db_data)
                        for item in all_db_data:
                            fleetname = item.get('fleetname','')
                            if fleetname not in fleet_code_from_api:
                                fleet_code_from_api.append(fleetname)
                        if fleet_code_from_api:  
                            fleet_str = " ,".join(fleet_code_from_api)
                            if summary_addition['fleet_info']:         
                                summary_addition['fleet_info'] = summary_addition['fleet_info'] + ", " + fleet_str
                            else:
                                summary_addition['fleet_info'] = fleet_str
                    
                
                if table_name== "material":
                    if all_db_data:
                        for item in all_db_data:
                            latest_article_number_value = item.get('latest_article_number','')
                            summary_addition['latest_article_number'] = latest_article_number_value
                            break

                if table_name== "inventory_stocks":
                    plant_Codes = []
                    global_stocks = []
                    if all_db_data:
                        for item in all_db_data:
                            plant_code = item.get('plantcode','')
                            global_stock = item.get('globalstock',0)
                            global_stocks.append(global_stock)
                            if plant_code:
                                plant_Codes.append(f"{plant_code} : {str(int(float(global_stock)))} ")

                        #summary_addition['global_stock']=  max(map(float, global_stocks)) 
                        summary_addition['global_stock']=  sum(map(float, global_stocks))
                        summary_addition['plant_Code']=  ", ".join(plant_Codes)

                if table_name== "last_known_supplier":
                    if all_db_data:
                        for item in all_db_data:
                            supplier_maturity_value = item.get('supplier_maturity','')
                            break
                
                if table_name== "sales_orders":
                    if all_db_data:
                        #print(f"{all_db_data =}")
                        valid_sales_data = sort_valid_dates_data(all_db_data,"sodate")
                        #print(f"{valid_sales_data =}")
                        final_sale_order = {}
                        for item in valid_sales_data:
                            if float(item.get("sale_unit_price",0)) :
                                final_sale_order = item
                                break
                        summary_addition['last_sales_date'] = final_sale_order.get('sodate','')
                        sale_price = final_sale_order.get('sale_unit_price',0)
                        summary_addition['last_sales_price'] = round(sale_price,2) if sale_price >1 else sale_price
                        summary_addition['currency'] = final_sale_order.get('currency','')
                        summary_addition['sonumber'] = final_sale_order.get('sonumber','')
                        summary_addition['customer'] = final_sale_order.get('customer','')
                        summary_addition['customer_name'] = final_sale_order.get('customer_name','')
            

                        estimated_sales_value = (enquiry_count * sale_price) if sale_price else 0
                        if estimated_sales_value:
                            summary_addition['estimated_sales_value'] = round(estimated_sales_value, 2) if estimated_sales_value > 1 else estimated_sales_value
                            summary_addition['estimated_sales_value_type'] = "sales_orders"
                            summary_addition['line_item_status'] = 'Processed'

                if table_name == "quotations_info":
                    if all_db_data: 
            
                        new_all_db_data= []
                        for item in all_db_data:
                            if item.get('netordervalue',0):
                                new_all_db_data.append(item)
                        # print(summary_addition['estimated_sales_value'])
                        # print(f"\n Q {new_all_db_data =}")
                        quotations_info_dicts = sort_by_validuntil(new_all_db_data)
                        #print(f"\n Q {quotations_info_dicts =}")                                    
                        if quotations_info_dicts and isinstance(quotations_info_dicts[0], dict):
                            final_quotation = quotations_info_dicts[0]
                            for item in quotations_info_dicts:
                                #print(f"\n {item = }")
                                if item.get("netordervalue",0):
                                    if float(item.get("netordervalue",0)) >1:
                                        final_quotation = item
                                        break
                            #print(f"\n {final_quotation = }")
                            if not summary_addition['estimated_sales_value']:
                                #summary_addition['estimated_sales_value'] = round(float(final_quotation.get('quotation_unit_price',0)) * enquiry_count)
                                estimated_q_sales_value = (float(final_quotation.get('quotation_unit_price',0)) * enquiry_count)
                                summary_addition['estimated_sales_value'] = round(estimated_q_sales_value,2) if estimated_q_sales_value >1 else estimated_q_sales_value
                                quotation_unit_price = final_quotation.get('quotation_unit_price',0)
                                summary_addition['last_sales_price'] = round(quotation_unit_price,2) if quotation_unit_price > 1 else quotation_unit_price 
                                summary_addition['last_sales_date'] =  final_quotation.get('validuntil',"")  
                                summary_addition['currency'] = final_quotation.get('currency','')

                                if summary_addition['estimated_sales_value']:
                                    summary_addition['estimated_sales_value_type'] = "quotations"
                                    summary_addition['line_item_status'] = 'Processed'
                                else:
                                    summary_addition['line_item_status'] = 'TC'

                #if not summary_addition['estimated_sales_value'] and new_all_db_data:
                # if not summary_addition['estimated_sales_value'] :
                #     summary_addition['line_item_status'] = 'TC'

                # estimated_sales_value = summary_addition['estimated_sales_value'] 

                # if estimated_sales_value >= 1000000:
                #     print("\n--------- TC Priority")
                #     summary_addition['line_item_status'] = "TC Priority"
                #     summary_addition['estimated_sales_value'] = 0
                #     estimated_sales_value = 0
                # print(f"\n-----------------{part_num= }-----------------------\n{summary_addition=}")
                # if estimated_sales_value:      
                #     if estimated_sales_value >= 7000:
                #             order_category = "High"
                #     elif estimated_sales_value < 1000:
                #         order_category = "Low"
                #     else:
                #         order_category = "Medium"

                #     summary_addition['order_category'] = order_category

                if table_name== "captivity_indicator":
                    sales_org= []
                    captivity = []
                    captivity_data = [item for item in all_db_data if  item.get('material5',"")]
                    captivity_with_org = ""
                    for item in captivity_data:
                        cap = item.get('material5',"")
                        org = item.get('salesorg',"")
                        captivity.append(cap)
                        sales_org.append(org)
                        captivity_with_org = captivity_with_org +f"{cap} : {org}, "

                    if captivity and sales_org:
                        unique_cap = list(dict.fromkeys(captivity))
                        #summary_addition['captivity_indicator'] = ", ".join(unique_cap)
                        #summary_addition['captivity_sales_org'] = captivity_with_org  
                        summary_addition['captivity_indicator'] = captivity_with_org
            
            except Exception as ex:
                LOGGER.error(f"For Partnumber:{part_num} | Error in processing {table_name}; Error : {ex} | { traceback.print_exc()}")
                final_status = "Fail"


        if not summary_addition['estimated_sales_value'] :
            summary_addition['line_item_status'] = 'TC'

        estimated_sales_value = summary_addition['estimated_sales_value'] 

        if estimated_sales_value >= 1000000:
            summary_addition['line_item_status'] = "TC Priority"
            summary_addition['estimated_sales_value'] = 0
            estimated_sales_value = 0

        if estimated_sales_value:      
            if estimated_sales_value >= 7000:
                    order_category = "High"
            elif estimated_sales_value < 1000:
                order_category = "Low"
            else:
                order_category = "Medium"

            summary_addition['order_category'] = order_category       


        if supplier_maturity_value and str(supplier_maturity_value).lower() == 'out Of panel':
            summary_addition['line_item_status'] = "TC"

        summary_table_update_status = False
        print(f"\n-----------------{part_num= }-----------------------\n{summary_addition=}")
        try:
            summary_table_update_status = Summary_agent.update_table(enquiry_line_item_id,summary_addition)
        except Exception:
            LOGGER.error(f"Error in updating Summery Table for Part number : {part_num} { traceback.print_exc()}")
            summary_addition = {}
            summary_addition['line_item_status'] = 'TC'
            summary_addition['order_category'] = 'Low'
            Summary_agent.update_table(enquiry_line_item_id,summary_addition)

        line_item_status = summary_addition.get('line_item_status',"")
        
        #print(f"\n-----------------{part_num= }-----------------------\n{line_item_status=}")
        #print(f"\n-----------------{part_num= }-----------------------\n{supplier_maturity_value=}")

        enaquiry_line_item_table_update_status = EnquiryLineItem_agent.update_line_item_status(enquiry_line_item_id,line_item_status)
        enquiry_line_item_status = line_item_status


        if final_status == "Sucess" and enaquiry_line_item_table_update_status and summary_table_update_status:
            final_status = "Sucess"
        return final_status, enquiry_line_item_status
    except Exception:
        LOGGER.error(f"\n\n-----------------Error in inserting data in DB for part:{part_num} { traceback.print_exc()}")
        return final_status,enquiry_line_item_status
        

# ✅ MAIN WORKFLOW
async def insert_marklogic_data_to_db_for_one_partunmber(marklogic_data,line_item):

    status = 'Fail'
    enquiry_line_item_status = "TC"
    if marklogic_data:
        db_agent = DB_TableAgent(ASYNC_DB_CONFIG)
        ##await db_agent.init_pool()
        part_num = line_item.get('partnumber',"")
        enquiry_count = 0
        try:
            mail_id = str(line_item.get('Mail_id',""))
            quantity = str(line_item.get('quantity', '')).strip()

            try:
                if quantity:
                    new_quantity = str(update_quantity(quantity))
                    enquiry_count = int(new_quantity) if '.' not in new_quantity else float(new_quantity)

            except :
                enquiry_count = 0

            enquiry_line_item_id = line_item.get('enquiry_line_item_id',"")
            material_id = line_item.get('material_id',"")
            if not material_id:
                material_id = str(uuid.uuid4())   ##random.randint(1000000, 9999999)
            #print(f"{material_id = }")
            if part_num :
                status,enquiry_line_item_status = await insert_data_in_all_db_tables(marklogic_data,part_num,mail_id,enquiry_count,enquiry_line_item_id,material_id,db_agent)
            
        except Exception:
            LOGGER.error(f"Error in insering Data in DB for Partnumber: {part_num} | { traceback.print_exc()}")
            #LOGGER.info(f"For Partnumber : {part_num} |  Data insertion in DB Failed")

        await db_agent.close()

        if status == "Sucess":
            LOGGER.info(f"For Partnumber : {part_num} |  All Data inserted in all DB Tables")
        return status,enquiry_line_item_status
    
    else:
        enquiry_line_item_id = line_item.get('enquiry_line_item_id',"")
        mail_id = line_item.get('Mail_id',"")
        summary_addition = {}
        summary_addition['line_item_status'] = 'TC'
        summary_addition['order_category'] = 'Low'
        Summary_agent.update_table(enquiry_line_item_id,summary_addition)

        EnquiryLineItem_agent.update_line_item_status(enquiry_line_item_id,enquiry_line_item_status)
        #Enquiry_agent.update_enquiry_status(mail_id,"Partially Processed")

        return status,enquiry_line_item_status

    
    #print("\n\n\n ------------###############################------------------------")
    ##await db_agent.display_data(table_name)


# async def test1():


    
#     mail_id = "AAMkADdjN2YxOTExLTIzZWQtNDlkOC04Y2I0LTMwMjQ1MTk1OTZkYQBGAAAAAAALt3MXl6HdQasiy2zPDOySBwDOFwaG0dLzTrFODHZXL3uKAAAikORxAABDvD1QRXq9Taj5pYv7l8O1AAQ0g-YBAAA="
#     enquiry_status = "processed"
#     Enquiry_agent.update_enquiry_status(mail_id,enquiry_status)

#     enquiry_line_item_id = "5434324"
#     line_item_status = "Processed"

#     EnquiryLineItem_agent.update_line_item_status(enquiry_line_item_id,line_item_status)



# if __name__ == "__main__":
#     asyncio.run(test1())








 