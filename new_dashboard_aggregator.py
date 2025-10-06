import os
import logging
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from zoneinfo import ZoneInfo
import pymongo
from pymongo.errors import ConnectionFailure
from dateutil import parser
from dotenv import load_dotenv

load_dotenv(dotenv_path=".env")

# --- Logging Configuration ---
LOG_DIR = "logs"
LOG_FILE = os.path.join(LOG_DIR, "dashboard_aggregator_debug.log")
os.makedirs(LOG_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.DEBUG, # Changed to DEBUG for detailed troubleshooting
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler(LOG_FILE, mode='a'), logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# --- Configuration ---
DEST_MONGO_URI = os.getenv("DASHBOARD_MONGO_URI", "mongodb+srv://voiceagentadmin:SuperSecure123!@voice-agent-prod-db.htvebby.mongodb.net/?retryWrites=true&w=majority&appName=voice-agent-prod-db")
DEST_DB_NAME = os.getenv("DASHBOARD_DB_NAME", "VoiceAgentDB")
DEST_PLATFORM_ANALYTICS_COLLECTION = "daily_platform_analytics"
DEST_COMPANY_ANALYTICS_COLLECTION = "daily_company_analytics"
DEST_COMPANIES_COLLECTION = "companies"
DEST_RECENT_CALL_TRACKER_COLLECTION = "recent_call_tracker_records"

CLIENT_CONFIGS = {
# "MAHE": {
#     "mongo_uri": os.getenv("MAHE_MONGO_URI", DEST_MONGO_URI),
#     "db_name": "mydb",
#     "collection_name": "MAHE",
#     "field_map": {"client": "client","call_direction": "call_direction","call_duration_seconds": "metadata.call_duration_seconds","last_disposition": "lastDisposition","rating": "rating","date_field_in_db": "Timestamp",   "phone_number": "phoneNumber","joined_status": "metadata.joined","name": "name","email": "email","call_start_time": "metadata.call_start_time","recording_url": "call_recording_link","callNotes": "callNotes"
#     }
# },
#     "USC": {
#     "mongo_uri": os.getenv("USC_MONGO_URI", DEST_MONGO_URI),
#     "db_name": "mydb",   
#     "collection_name": "USC",
#     "field_map": {"client": "client","call_direction": "call_direction","call_duration_seconds": "metadata.call_duration_seconds","last_disposition": "lastDisposition","rating": "rating","date_field_in_db": "Timestamp",  "phone_number": "phoneNumber","joined_status": "metadata.joined","name": "name","email": "email","call_start_time": "metadata.call_start_time","recording_url": "call_recording_link","callNotes": "callNotes"
#     }
# },

# "AIMS": {
#     "mongo_uri": os.getenv("AIMS_MONGO_URI", DEST_MONGO_URI),
#     "db_name": "mydb", 
#     "collection_name": "AIMS",
#     "field_map": {"client": "client","call_direction": "call_direction","call_duration_seconds": "metadata.call_duration_seconds","last_disposition": "lastDisposition","rating": "rating","date_field_in_db": "Timestamp",  "phone_number": "phoneNumber","joined_status": "metadata.joined","name": "name","email": "email","call_start_time": "metadata.call_start_time","recording_url": "call_recording_link","callNotes": "callNotes"
#     }
# },
# "UPES": {
    #     "mongo_uri": os.getenv("UPES_MONGO_URI", DEST_MONGO_URI),
    #     "db_name": "VoiceAgentDB", "collection_name": "upes_main",
    #     "field_map": { "client": "client", "call_direction": "call_direction", "call_duration_seconds": "metadata.call_duration_seconds", "last_disposition": "lastDisposition", "rating": "rating", "date_field_in_db": "metadata.date", "phone_number": "phoneNumber", "joined_status": "metadata.joined", "name": "name", "email": "email", "call_start_time": "metadata.call_start_time", "recording_url": "call_recording_link" }
    # },

"Realm": {
        "mongo_uri": os.getenv("REALM_MONGO_URI", DEST_MONGO_URI),
        "db_name": "VoiceAgentDB", "collection_name": "Realm",
        "field_map": { "client": "client", "call_direction": "call_direction", "call_duration_seconds": "metadata.call_duration_seconds", "last_disposition": "lastDisposition", "rating": "rating", "date_field_in_db": "Timestamp", "phone_number": "phoneNumber", "joined_status": "metadata.joined", "name": "name", "email": "email", "call_start_time": "metadata.call_start_time", "recording_url": "call_recording_link" }
    },
"WeddingVerse": {
    "mongo_uri": os.getenv("WEDDINGVERSE_MONGO_URI", DEST_MONGO_URI),
    "db_name": "VoiceAgentDB", "collection_name": "wedding_verse_call_logs",
    "field_map": { "client": "client", "call_direction": "call_direction", "call_duration_seconds": "metadata.call_duration_seconds", "vendor_interest": "vendor_interest", "date_field_in_db": "Timestamp", "phone_number": "phoneNumber", "name": "name", "email": "vendorEmail", "call_start_time": "metadata.call_start_time", "recording_url": "gcp_recording_url" }
    },
"Luna": {
    "mongo_uri": os.getenv("LUNA_MONGO_URI", DEST_MONGO_URI),
    "db_name": "VoiceAgentDB",
    "collection_name": "luna",
    "field_map": {"client": "client","call_direction": "call_direction","call_duration_seconds": "metadata.call_duration_seconds","last_disposition": "lastDisposition","rating": "rating","date_field_in_db": "Timestamp","phone_number": "phoneNumber","joined_status": "metadata.joined","name": "name","email": "email","call_start_time": "metadata.call_start_time","recording_url": "call_recording_link"}
}
}

# --- Helper Functions ---

def get_mongo_client(uri: str) -> pymongo.MongoClient:
    try:
        client = pymongo.MongoClient(uri)
        client.admin.command('ping')
        logger.info(f"Successfully connected to MongoDB: {uri.split('@')[-1].split('/')[0]}")
        return client
    except ConnectionFailure as e:
        logger.error(f"ERROR: Could not connect to MongoDB at {uri}: {e}")
        raise

def get_nested_field(doc: dict, path: str):
    if not isinstance(path, str) or not path: return None
    parts = path.split('.')
    current = doc
    for part in parts:
        if isinstance(current, dict) and part in current: current = current[part]
        else: return None
    return current

def _get_call_date_from_record(doc: dict, config: dict) -> tuple[datetime | None, datetime | None]:
    ist_timezone = ZoneInfo("Asia/Kolkata")
    primary_field_path = config["field_map"]["date_field_in_db"]
    
    date_val = get_nested_field(doc, primary_field_path)
    
    dt_full_ist = None # This will hold the full datetime in IST
    
    if isinstance(date_val, datetime):
        # If it's already a datetime object (e.g., from MongoDB BSON Date), assume it's UTC if naive
        if date_val.tzinfo is None:
            dt_utc = date_val.replace(tzinfo=timezone.utc) # Assume naive BSON Date is UTC
        else:
            dt_utc = date_val.astimezone(timezone.utc)
        dt_full_ist = dt_utc.astimezone(ist_timezone)
        logger.debug(f"  _get_call_date_from_record: BSON Date '{date_val}' -> Full IST: {dt_full_ist.isoformat()} (tzinfo: {dt_full_ist.tzinfo})")
    elif isinstance(date_val, str) and date_val.strip():
        try:
            dt_parsed = parser.parse(date_val)
            logger.debug(f"  _get_call_date_from_record: Parsed string '{date_val}' -> {dt_parsed.isoformat()} (tzinfo: {dt_parsed.tzinfo})")
            
            if dt_parsed.tzinfo is None:
                # If parsed datetime is naive, handle based on the field's expected timezone
                if primary_field_path == "Timestamp":
                    # Timestamp is expected to be UTC if naive (though logs show it's usually TZ-aware IST), so make naive parsed datetime UTC-aware
                    dt_utc = dt_parsed.replace(tzinfo=timezone.utc)
                    logger.debug(f"  _get_call_date_from_record: Naive Timestamp assumed UTC: {dt_utc.isoformat()}")
                elif primary_field_path == "metadata.date":
                    # metadata.date is expected to be IST, so just set its tzinfo
                    dt_full_ist = dt_parsed.replace(tzinfo=ist_timezone)
                    logger.debug(f"  _get_call_date_from_record: Naive metadata.date assumed IST: {dt_full_ist.isoformat()}")
                else: # Fallback for other naive strings, assume UTC
                    dt_utc = dt_parsed.replace(tzinfo=timezone.utc)
                    logger.debug(f"  _get_call_date_from_record: Naive fallback assumed UTC: {dt_utc.isoformat()}")
            else:
                # If already timezone-aware, convert to UTC for consistent handling
                dt_utc = dt_parsed.astimezone(timezone.utc)
                logger.debug(f"  _get_call_date_from_record: TZ-aware converted to UTC: {dt_utc.isoformat()}")
            
            # If dt_full_ist was not set (i.e., it came from a UTC-based field), convert from dt_utc
            if dt_full_ist is None and 'dt_utc' in locals(): # Check if dt_utc was defined
                dt_full_ist = dt_utc.astimezone(ist_timezone)
                logger.debug(f"  _get_call_date_from_record: Converted UTC to IST: {dt_full_ist.isoformat()} (tzinfo: {dt_full_ist.tzinfo})")

        except (parser.ParserError, ValueError, TypeError) as e:
            logger.debug(f"Could not parse date field '{primary_field_path}' with value '{date_val}': {e}.")
            dt_full_ist = None

    if dt_full_ist:
        # CRITICAL: Ensure the tzinfo is always the exact ZoneInfo("Asia/Kolkata") instance
        # This helps with direct datetime object comparisons later.
        dt_full_ist = dt_full_ist.astimezone(ist_timezone) 
        call_date_midnight = dt_full_ist.replace(hour=0, minute=0, second=0, microsecond=0)
        logger.debug(f"  _get_call_date_from_record: Final IST Midnight: {call_date_midnight.isoformat()} (tzinfo: {call_date_midnight.tzinfo})")
        return call_date_midnight, dt_full_ist
    
    logger.debug(f"  _get_call_date_from_record: No valid IST datetime could be determined for '{date_val}'.")
    return None, None

def parse_duration(duration_seconds) -> float:
    if duration_seconds is None: 
        logger.debug(f"Duration is None. Returning 0.0.")
        return 0.0
    try:
        if isinstance(duration_seconds, (int, float)): return float(duration_seconds)
        if isinstance(duration_seconds, str):
            cleaned_duration = duration_seconds.strip()
            if cleaned_duration: return float(cleaned_duration)
        logger.debug(f"Duration string '{duration_seconds}' is empty or whitespace. Returning 0.0.")
        return 0.0
    except (ValueError, TypeError):
        logger.debug(f"Failed to parse duration '{duration_seconds}'. Returning 0.0.")
        return 0.0

def get_ist_date_midnight(target_date: datetime = None) -> datetime:
    ist_timezone = ZoneInfo("Asia/Kolkata")
    if target_date is None:
        now_ist = datetime.now(ist_timezone)
        return now_ist.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        # Ensure the target_date also uses the exact ZoneInfo instance
        if target_date.tzinfo is None: target_date = target_date.replace(tzinfo=ist_timezone)
        else: target_date = target_date.astimezone(ist_timezone)
        return target_date.replace(hour=0, minute=0, second=0, microsecond=0)

def map_duration_to_breakdown_label(duration_seconds: float) -> str:
    if duration_seconds < 60: return "<1 min"
    elif 60 <= duration_seconds < 180: return "1-3 mins"
    elif 180 <= duration_seconds < 300: return "3-5 mins"
    elif 300 <= duration_seconds < 600: return "5-10 mins"
    else: return ">10 mins"

def map_rating_to_tonality_label(rating: str) -> str:
    rating_lower = str(rating).lower() if rating else ""
    if "warm" in rating_lower or "yes" in rating_lower: return "Warm"
    elif "cold" in rating_lower or "no" in rating_lower: return "Cold"
    return "Can't Decide"

def get_answered_breakdown_label(client_name: str, disposition: str, joined_status: str, vendor_interest_val: str) -> str:
    if client_name == "WeddingVerse":
        if vendor_interest_val is None or str(vendor_interest_val).strip() == '': return "Not Answered"
        elif str(vendor_interest_val).lower() == "no": return "Not Interested"
        elif str(vendor_interest_val).lower() == "yes": return "Interested"
        else: return "Unclear"
    else:
        joined_lower = str(joined_status).lower() if joined_status is not None else ''
        if joined_lower == "no" or joined_status is None: return "Not Answered"
        elif joined_lower == "yes":
            disposition_lower = str(disposition).lower() if disposition else ""
            if "interested" in disposition_lower: return "Interested"
            elif "callback" in disposition_lower: return "Call Back"
            elif "not sure" in disposition_lower: return "Not Sure"
            else: return "Unclear"
        else: return "Unclear"

# --- Call Tracker Aggregation ---
def aggregate_call_tracker_data(days_to_keep: int = 30):
    ist_timezone = ZoneInfo("Asia/Kolkata")
    current_ist_time = datetime.now(ist_timezone)
    logger.info(f"\n--- Starting Call Tracker Data Aggregation for last {days_to_keep} days (IST) ---")
    dest_client = None
    try:
        dest_client = get_mongo_client(DEST_MONGO_URI)
        dest_db = dest_client[DEST_DB_NAME]
        tracker_collection = dest_db[DEST_RECENT_CALL_TRACKER_COLLECTION]

        cutoff_date_ist = (current_ist_time - timedelta(days=days_to_keep)).replace(hour=0, minute=0, second=0, microsecond=0)
        delete_result = tracker_collection.delete_many({"date": {"$lt": cutoff_date_ist}})
        logger.info(f"🧹 Removed {delete_result.deleted_count} records older than {days_to_keep} days.")

        
        # Delete old records (optional cleanup)
        # delete_result = tracker_collection.delete_many({"date": {"$lt": cutoff_date_ist.replace(hour=0, minute=0, second=0, microsecond=0)}})
        # logger.info(f"Cleaned up {delete_result.deleted_count} old call tracker records.")

        today_start = current_ist_time.replace(hour=0, minute=0, second=0, microsecond=0)
        today_end = today_start + timedelta(days=1)

        for client_name, config in CLIENT_CONFIGS.items():
            logger.info(f"Processing call tracker data for client: {client_name}")
            source_client = None
            try:
                source_client = get_mongo_client(config["mongo_uri"])
                source_db = source_client[config["db_name"]]
                source_collection = source_db[config["collection_name"]]
                
                # Calculate the start date for the query (IST midnight)
                query_start_date_ist_midnight = (current_ist_time - timedelta(days=days_to_keep)).replace(hour=0, minute=0, second=0, microsecond=0)
                
                # Construct the date query specifically for this client's date field type
                date_field_path = config["field_map"]["date_field_in_db"]
                client_specific_query = {"client": client_name}

                if date_field_path == "Timestamp": # Realm, WeddingVerse
                    # Timestamp is an ISO string, and logs show it's already in IST with offset.
                    # Query directly using IST ISO string representation for accurate lexicographical comparison.
                    client_specific_query[date_field_path] = {"$gte": today_start.isoformat(), "$lt": today_end.isoformat()}
                elif date_field_path == "metadata.date": # UPES
                    client_specific_query[date_field_path] = today_start.strftime("%Y-%m-%d")
                else:
                    client_specific_query[date_field_path] = {"$gte": today_start.astimezone(timezone.utc), "$lt": today_end.astimezone(timezone.utc)}

                calls_cursor = source_collection.find(client_specific_query)
                records_processed = 0
                
                for call in calls_cursor:
                    call_date_ist_midnight, dt_ist_for_time_extraction = _get_call_date_from_record(call, config)
                    
                    # Ensure the call actually belongs to the desired date range in IST
                    # The query should ideally filter this, but this is a robust double-check.
                    if not call_date_ist_midnight:
                        continue
                    
                    records_processed += 1
                    extracted_call = {cf: get_nested_field(call, sp) for cf, sp in config["field_map"].items()}
                    print(f"👍👍Extracted Call Data for {client_name}: {extracted_call}") # Debug print
                    time_str = "N/A"
                    if dt_ist_for_time_extraction:
                        time_str = dt_ist_for_time_extraction.strftime("%I:%M %p")
                    elif extracted_call.get("call_start_time"):
                        try:
                            time_part = str(extracted_call["call_start_time"]).split('.')[0]
                            time_obj = datetime.strptime(time_part, "%H:%M:%S").time()
                            time_str = time_obj.strftime("%I:%M %p")
                        except ValueError:
                            time_str = str(extracted_call["call_start_time"])
                    
                    rating_to_map = extracted_call.get("vendor_interest") if client_name == "WeddingVerse" else extracted_call.get("rating")
                    
                    tracker_doc = {
                        "client": client_name, "name": extracted_call.get("name"), "email": extracted_call.get("email"),
                        "call_type": extracted_call.get("call_direction"), "phone_number": extracted_call.get("phone_number"),
                        "time": time_str, "rating": map_rating_to_tonality_label(rating_to_map),
                        "action": "View Details", "recording_url": extracted_call.get("recording_url"),
                        "date": call_date_ist_midnight, "created_at": datetime.now(ist_timezone),
                        "callNotes": extracted_call.get("callNotes", "")
                        
                    }
                    
                    # Use a unique identifier for upserting (e.g., _id from source if available, or a combination of fields)
                    # Assuming _id is unique for each call in the source collection
                    source_id = call.get("_id")
                    if source_id:
                        tracker_collection.update_one(
                            {"_id": source_id},
                            {"$set": tracker_doc}, upsert=True
                        )
                    else:
                        # Fallback if _id is missing, use phone number and date
                        tracker_collection.update_one(
                            {"client": client_name, "phone_number": extracted_call.get("phone_number"), "date": call_date_ist_midnight},
                            {"$set": tracker_doc}, upsert=True
                        )

                logger.info(f"Processed {records_processed} call tracker records for {client_name}.")
            except Exception as e:
                logger.error(f"Failed to process call tracker data for client {client_name}: {e}", exc_info=True)
            finally:
                if source_client: source_client.close()
    except Exception as e:
        logger.critical(f"CRITICAL ERROR: Failed to aggregate call tracker data: {e}", exc_info=True)
    finally:
        if dest_client: dest_client.close()
    logger.info(f"\n--- Call Tracker Data Aggregation Completed ---")

# --- Main Daily Aggregation ---
def aggregate_daily_data(start_date_ist: datetime = None, end_date_ist: datetime = None):
    start_date_ist = get_ist_date_midnight(start_date_ist)
    end_date_ist = get_ist_date_midnight(end_date_ist)
    
    if start_date_ist > end_date_ist:
        logger.error("Error: start_date_ist cannot be after end_date_ist.")
        return
    
    current_date_to_process = start_date_ist
    
    while current_date_to_process <= end_date_ist:
        logger.info(f"\n--- Starting Daily Aggregation for {current_date_to_process.strftime('%Y-%m-%d')} (IST) ---")
        
        platform_daily_aggregates = defaultdict(float)
        company_daily_aggregates = defaultdict(lambda: {
            "active_agents": 0, "total_calls": 0, "total_duration_seconds": 0.0,
            "answered_calls": 0, "not_answered_calls": 0,
            "answered_breakdown": defaultdict(int), "duration_breakdown": defaultdict(int),
            "tonality_summary": defaultdict(int)
        })
        
        for client_name, config in CLIENT_CONFIGS.items():
            logger.info(f"Processing raw data for client: {client_name} for date {current_date_to_process.strftime('%Y-%m-%d')}")
            source_client = None
            try:
                source_client = get_mongo_client(config["mongo_uri"])
                source_db = source_client[config["db_name"]]
                source_collection = source_db[config["collection_name"]]
                
                # Define the start and end of the target day in IST
                target_day_start_ist = current_date_to_process
                target_day_end_ist = current_date_to_process + timedelta(days=1)
                
                # Construct the date query specifically for this client's date field type
                date_field_path = config["field_map"]["date_field_in_db"]
                
                client_specific_query = {"client": client_name}

                if date_field_path == "Timestamp": # Realm, WeddingVerse
                    # Timestamp is an ISO string, and logs show it's already in IST with offset.
                    # Query directly using IST ISO string representation for accurate lexicographical comparison.
                    client_specific_query[date_field_path] = {"$gte": target_day_start_ist.isoformat(), "$lt": target_day_end_ist.isoformat()}
                elif date_field_path == "metadata.date": # UPES
                    # metadata.date is a YYYY-MM-DD string, so query directly with the string
                    client_specific_query[date_field_path] = current_date_to_process.strftime("%Y-%m-%d")
                else:
                    # Fallback for BSON Date objects if any collection uses them
                    # BSON Dates are stored as UTC, so convert IST range to UTC for query.
                    target_day_start_utc = target_day_start_ist.astimezone(timezone.utc)
                    target_day_end_utc = target_day_end_ist.astimezone(timezone.utc)
                    client_specific_query[date_field_path] = {"$gte": target_day_start_utc, "$lt": target_day_end_utc}

                logger.debug(f"DEBUG: Querying {config['collection_name']} with filter: {client_specific_query}")
                calls_cursor = source_collection.find(client_specific_query)
                call_count_for_client = 0
                
                for call in calls_cursor:
                    call_date_ist_midnight, _ = _get_call_date_from_record(call, config)
                    
                    # Robust comparison using the consistently formed IST midnight datetimes
                    # This check is crucial to filter out records that might be fetched by a broad query
                    # but actually belong to a different IST day.
                    if not call_date_ist_midnight:
                        if logger.isEnabledFor(logging.DEBUG):
                            logger.debug(f"Skipping call {call.get('_id', 'N/A')} for {client_name} because date parsing failed. Raw Date: {get_nested_field(call, date_field_path)}")
                        continue
                    
                    if call_date_ist_midnight != current_date_to_process:
                        if logger.isEnabledFor(logging.DEBUG):
                            logger.debug(f"Skipping call {call.get('_id', 'N/A')} for {client_name}. Raw Date: {get_nested_field(call, date_field_path)}. Parsed IST Midnight: {call_date_ist_midnight.isoformat()} (tzinfo: {call_date_ist_midnight.tzinfo}), Target IST Midnight: {current_date_to_process.isoformat()} (tzinfo: {current_date_to_process.tzinfo}). Mismatch.")
                        continue
                    
                    extracted_call = {cf: get_nested_field(call, sp) for cf, sp in config["field_map"].items()}
                    
                    # parse_duration will return 0.0 if the field is missing or unparseable
                    call_duration = parse_duration(extracted_call.get("call_duration_seconds"))
                    
                    call_count_for_client += 1
                    
                    answered_label = get_answered_breakdown_label(client_name, extracted_call.get("last_disposition"), extracted_call.get("joined_status"), extracted_call.get("vendor_interest"))
                    rating = extracted_call.get("vendor_interest") if client_name == "WeddingVerse" else extracted_call.get("rating")
                    call_direction = str(extracted_call.get("call_direction", "")).strip().lower()
                    call_revenue = (call_duration / 60) * 0.05
                    
                    platform_daily_aggregates["total_calls"] += 1
                    platform_daily_aggregates["total_duration_seconds"] += call_duration
                    platform_daily_aggregates["total_revenue"] += call_revenue
                    
                    if call_direction == "outbound":
                        platform_daily_aggregates["outbound_calls"] += 1
                        platform_daily_aggregates["outbound_revenue"] += call_revenue
                    elif call_direction == "inbound":
                        platform_daily_aggregates["inbound_calls"] += 1
                        platform_daily_aggregates["inbound_revenue"] += call_revenue
                    
                    company_agg = company_daily_aggregates[client_name]
                    if answered_label not in ["Not Answered", "Not Interested"]: company_agg["answered_calls"] += 1
                    else: company_agg["not_answered_calls"] += 1
                    
                    company_agg["total_calls"] += 1
                    company_agg["total_duration_seconds"] += call_duration
                    company_agg["answered_breakdown"][answered_label] += 1
                    company_agg["duration_breakdown"][map_duration_to_breakdown_label(call_duration)] += 1
                    company_agg["tonality_summary"][map_rating_to_tonality_label(rating)] += 1
                
                if call_count_for_client > 0:
                    # Set active agents to 1 for any company with calls, as requested
                    company_daily_aggregates[client_name]["active_agents"] = 1
                
                logger.info(f"Processed {call_count_for_client} valid calls for {client_name}.")
            except Exception as e:
                logger.error(f"Failed to process raw data for client {client_name}: {e}", exc_info=True)
            finally:
                if source_client: source_client.close()
        
        # --- Apply Dashboard Overrides ---
        # As requested, set active agents to 1 and active companies to 3
        platform_daily_active_agents_count = 1
        platform_daily_active_companies_count = 3
        
        dest_client = None
        try:
            dest_client = get_mongo_client(DEST_MONGO_URI)
            dest_db = dest_client[DEST_DB_NAME]
            time_ranges = {"7d": 7, "30d": 30, "12m": 366}
            platform_rolling_data = {}
            
            for suffix, days in time_ranges.items():
                start_date_for_rolling = current_date_to_process - timedelta(days=days - 1)
                historical_docs = list(dest_db[DEST_PLATFORM_ANALYTICS_COLLECTION].find({"date": {"$gte": start_date_for_rolling, "$lt": current_date_to_process}}))
                
                rolling_totals = defaultdict(float)
                for d in historical_docs:
                    rolling_totals["total_calls"] += d.get("total_calls", 0)
                    rolling_totals["total_duration_seconds"] += d.get("total_duration_seconds", 0.0)
                    rolling_totals["total_revenue"] += d.get("total_revenue", 0.0)
                    # Use the overridden active agents count for historical data
                    rolling_totals["active_agents"] += d.get("active_agents", 0) 
                    rolling_totals["outbound_calls"] += d.get("breakdown_by_type", {}).get("outbound", {}).get("count", 0)
                    rolling_totals["outbound_revenue"] += d.get("breakdown_by_type", {}).get("outbound", {}).get("revenue", 0.0)
                    rolling_totals["inbound_calls"] += d.get("breakdown_by_type", {}).get("inbound", {}).get("count", 0)
                    rolling_totals["inbound_revenue"] += d.get("breakdown_by_type", {}).get("inbound", {}).get("revenue", 0.0)
                
                platform_rolling_data[suffix] = {
                    "total_calls": rolling_totals["total_calls"] + platform_daily_aggregates["total_calls"],
                    "total_duration_seconds": rolling_totals["total_duration_seconds"] + platform_daily_aggregates["total_duration_seconds"],
                    "total_revenue": rolling_totals["total_revenue"] + platform_daily_aggregates["total_revenue"],
                    # Use the overridden active agents count for today's data
                    "active_agents": 1,
                    "breakdown_by_type": {
                        "outbound": {"count": rolling_totals["outbound_calls"] + platform_daily_aggregates["outbound_calls"], "revenue": rolling_totals["outbound_revenue"] + platform_daily_aggregates["outbound_revenue"]},
                        "inbound": {"count": rolling_totals["inbound_calls"] + platform_daily_aggregates["inbound_calls"], "revenue": rolling_totals["inbound_revenue"] + platform_daily_aggregates["inbound_revenue"]}
                    }
                }
            
            platform_doc = {
                "date": current_date_to_process, 
                "active_companies": platform_daily_active_companies_count, # Overridden to 3
                "active_agents": platform_daily_active_agents_count, # Overridden to 1
                "total_calls": platform_daily_aggregates["total_calls"],
                "total_duration_seconds": platform_daily_aggregates["total_duration_seconds"], 
                "total_revenue": platform_daily_aggregates["total_revenue"],
                "breakdown_by_type": {"outbound": {"count": platform_daily_aggregates["outbound_calls"], "revenue": platform_daily_aggregates["outbound_revenue"]}, "inbound": {"count": platform_daily_aggregates["inbound_calls"], "revenue": platform_daily_aggregates["inbound_revenue"]}},
                "created_at": datetime.now(timezone.utc)
            }
            
            for suffix, data in platform_rolling_data.items():
                platform_doc[f"total_calls_{suffix}"] = data["total_calls"]
                platform_doc[f"total_duration_seconds_{suffix}"] = data["total_duration_seconds"]
                platform_doc[f"total_revenue_{suffix}"] = data["total_revenue"]
                platform_doc[f"active_agents_{suffix}"] = data["active_agents"]
                platform_doc[f"breakdown_by_type_{suffix}"] = data["breakdown_by_type"]
            
            dest_db[DEST_PLATFORM_ANALYTICS_COLLECTION].update_one({"date": current_date_to_process}, {"$set": platform_doc}, upsert=True)
            logger.info(f"✅ Stored daily_platform_analytics for {current_date_to_process.strftime('%Y-%m-%d')}.")
            
            all_companies = set(company_daily_aggregates.keys()) | set(dest_db[DEST_COMPANY_ANALYTICS_COLLECTION].distinct("company_name"))
            
            for company_name in all_companies:
                company_rolling_data = {}
                for suffix, days in time_ranges.items():
                    start_date_for_rolling = current_date_to_process - timedelta(days=days - 1)
                    historical_docs = list(dest_db[DEST_COMPANY_ANALYTICS_COLLECTION].find({"company_name": company_name, "date": {"$gte": start_date_for_rolling, "$lt": current_date_to_process}}))
                    
                    today_agg = company_daily_aggregates.get(company_name, {})
                    
                    total_calls_range = sum(d.get("total_calls", 0) for d in historical_docs) + today_agg.get("total_calls", 0)
                    total_duration_seconds_range = sum(d.get("total_duration_seconds", 0.0) for d in historical_docs) + today_agg.get("total_duration_seconds", 0.0)
                    answered_calls_range = sum(d.get("answered_calls", 0) for d in historical_docs) + today_agg.get("answered_calls", 0)
                    not_answered_calls_range = sum(d.get("not_answered_calls", 0) for d in historical_docs) + today_agg.get("not_answered_calls", 0)
                    
                    # Use the overridden active agents count (1) for the rolling sum
                    active_agents_range = 1 if (today_agg.get("active_agents", 0) > 0 or any(d.get("active_agents", 0) > 0 for d in historical_docs)) else 0
                    
                    answered_breakdown, duration_breakdown, tonality_summary = defaultdict(int), defaultdict(int), defaultdict(int)
                    for doc_list in [historical_docs, [today_agg]]:
                        for d in doc_list:
                            for k, v in d.get("answered_breakdown", {}).items(): answered_breakdown[k] += v
                            for k, v in d.get("duration_breakdown", {}).items(): duration_breakdown[k] += v
                            for k, v in d.get("tonality_summary", {}).items(): tonality_summary[k] += v
                    
                    company_rolling_data[suffix] = {
                        "total_calls": total_calls_range,
                        "total_duration_seconds": total_duration_seconds_range,
                        "answered_calls": answered_calls_range,
                        "not_answered_calls": not_answered_calls_range,
                        "connect_rate": round((answered_calls_range / total_calls_range) * 100, 2) if total_calls_range > 0 else 0.0,
                        "active_agents": active_agents_range,
                        "answered_breakdown": dict(answered_breakdown), "duration_breakdown": dict(duration_breakdown), "tonality_summary": dict(tonality_summary)
                    }
                
                daily_agg = company_daily_aggregates.get(company_name, {})
                total_calls_daily = daily_agg.get("total_calls", 0)
                
                company_doc = {
                    "date": current_date_to_process, "company_name": company_name,
                    "active_agents": daily_agg.get("active_agents", 0), 
                    "total_calls": total_calls_daily,
                    "total_duration_seconds": daily_agg.get("total_duration_seconds", 0.0), 
                    "answered_calls": daily_agg.get("answered_calls", 0),
                    "not_answered_calls": daily_agg.get("not_answered_calls", 0),
                    "connect_rate": round((daily_agg.get("answered_calls", 0) / total_calls_daily) * 100, 2) if total_calls_daily > 0 else 0.0,
                    "upcoming_billing_usd": round((company_rolling_data.get("30d", {}).get("total_duration_seconds", 0.0) / 60) * 0.05, 2),
                    "answered_breakdown": dict(daily_agg.get("answered_breakdown", {})), 
                    "duration_breakdown": dict(daily_agg.get("duration_breakdown", {})), 
                    "tonality_summary": dict(daily_agg.get("tonality_summary", {})),
                    "created_at": datetime.now(timezone.utc)
                }
                
                for suffix, data in company_rolling_data.items():
                    for key, value in data.items(): company_doc[f"{key}_{suffix}"] = value
                
                dest_db[DEST_COMPANY_ANALYTICS_COLLECTION].update_one({"date": current_date_to_process, "company_name": company_name}, {"$set": company_doc}, upsert=True)
                logger.info(f"✅ Stored daily_company_analytics for {company_name} on {current_date_to_process.strftime('%Y-%m-%d')}.")
                
                summary_12m = company_rolling_data.get("12m", {})
                company_summary_update = {
                    "summary.bill_amount": round(summary_12m.get("total_duration_seconds", 0.0) / 60 * 0.05, 2),
                    "summary.active_agents": summary_12m.get("active_agents", 0),
                    "summary.total_calls_made": summary_12m.get("total_calls", 0),
                    "summary.total_hours": round(summary_12m.get("total_duration_seconds", 0.0) / 3600, 2),
                    "summary.connect_rate": summary_12m.get("connect_rate", 0.0)
                }
                dest_db[DEST_COMPANIES_COLLECTION].update_one({"name": company_name}, {"$set": company_summary_update}, upsert=True)
                logger.info(f"✅ Updated summary for company '{company_name}'.")
        
        except Exception as e:
            logger.critical(f"CRITICAL ERROR: Failed to store aggregated data for date {current_date_to_process.strftime('%Y-%m-%d')}: {e}", exc_info=True)
        finally:
            if dest_client: dest_client.close()
        
        logger.info(f"\n--- Daily Aggregation Completed for {current_date_to_process.strftime('%Y-%m-%d')} (IST) ---")
        current_date_to_process += timedelta(days=1)

if __name__ == "__main__":
    ist_timezone = ZoneInfo("Asia/Kolkata")
    today_start = datetime.now(ist_timezone).replace(hour=0, minute=0, second=0, microsecond=0)
    
    logger.info(f"\n--- Running DAILY aggregation for today: {today_start.strftime('%Y-%m-%d')} ---")
    aggregate_daily_data(start_date_ist=today_start, end_date_ist=today_start)

    logger.info("\n--- Running CALL TRACKER aggregation to sync recent calls ---")
    aggregate_call_tracker_data(days_to_keep=30)
