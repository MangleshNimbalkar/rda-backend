from flask import Flask, request, jsonify, send_file
from flask_cors import CORS
from flask_socketio import SocketIO, emit
import json
import os
import threading
import time
from datetime import datetime
import pandas as pd
from impala.dbapi import connect
from data_processor import process_data_parallel
from concurrent.futures import ThreadPoolExecutor
import logging
import multiprocessing

app = Flask(__name__)
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

# Global variables for caching
cached_features = []
cached_vendors = []
feature_vendor_mapping = {}
connection_config = {}
processing_status = {"status": "idle", "progress": 0, "message": ""}
progress_details = {
    "fetch": {"progress": 0, "message": ""},
    "process": {"progress": 0, "message": ""},
    "insert": {"progress": 0, "message": ""}
}

# Configure logging
logging.basicConfig(level=logging.INFO)

@app.route('/api/test-connection', methods=['POST'])
def test_connection():
    """Test database connection with user credentials"""
    try:
        data = request.json
        username = data.get('username')
        password = data.get('password')
        
        conn = connect(
            host='cbdp-impala-prod.muc.infineon.com',
            database="dwhrd_optimard2_hub",
            port=21050,
            user=username,
            password=password,
            auth_mechanism='LDAP',
            use_ssl=True
        )
        
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.fetchone()
        
        # Store connection config globally
        global connection_config
        connection_config = {
            'username': username,
            'password': password
        }
        
        cursor.close()
        conn.close()
        
        return jsonify({"success": True, "message": "Connection successful"})
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 400

@app.route('/api/get-feature-vendor-mapping', methods=['GET'])
def get_feature_vendor_mapping():
    """Get feature-vendor mapping from database or cache file"""
    global feature_vendor_mapping
    
    # Try to read from cache file first
    if os.path.exists('feature_vendor_mapping.json'):
        try:
            with open('feature_vendor_mapping.json', 'r', encoding='utf-8') as f:
                mapping = json.load(f)
                feature_vendor_mapping = mapping
                return jsonify({"mapping": mapping, "success": True})
        except Exception as e:
            print(f"Error reading feature_vendor_mapping.json: {e}")
    
    # If file doesn't exist, fetch from database
    try:
        conn = connect(
            host='cbdp-impala-prod.muc.infineon.com',
            database="dwhrd_optimard2_hub",
            port=21050,
            user=connection_config['username'],
            password=connection_config['password'],
            auth_mechanism='LDAP',
            use_ssl=True
        )
        
        cursor = conn.cursor()
        # Fetch feature-vendor mapping
        cursor.execute("""
            SELECT DISTINCT rc_feature, rc_vendor 
            FROM mdl_license_event 
            WHERE rc_feature IS NOT NULL AND rc_vendor IS NOT NULL
            ORDER BY rc_feature, rc_vendor
        """)
        
        rows = cursor.fetchall()
        mapping = {}
        
        for row in rows:
            feature, vendor = row
            if feature not in mapping:
                mapping[feature] = []
            if vendor not in mapping[feature]:
                mapping[feature].append(vendor)
        
        # Cache to file
        with open('feature_vendor_mapping.json', 'w', encoding='utf-8') as f:
            json.dump(mapping, f, indent=2)
        
        feature_vendor_mapping = mapping
        
        cursor.close()
        conn.close()
        
        return jsonify({"mapping": mapping, "success": True})
    except Exception as e:
        return jsonify({"error": str(e), "success": False}), 500

@app.route('/api/refresh-mapping', methods=['POST'])
def refresh_mapping():
    """Refresh feature-vendor mapping by deleting cache file"""
    try:
        if os.path.exists('feature_vendor_mapping.json'):
            os.remove('feature_vendor_mapping.json')
        
        global feature_vendor_mapping
        feature_vendor_mapping = {}
        
        return jsonify({"message": "Mapping refreshed successfully", "success": True})
    except Exception as e:
        return jsonify({"error": str(e), "success": False}), 500
@app.route('/api/get-features', methods=['GET'])
def get_features():
    """Get unique rc_feature list from database or cache file"""
    global cached_features
    
    # Try to read from cache file first
    if os.path.exists('rc_features.txt'):
        try:
            with open('rc_features.txt', 'r', encoding='utf-8') as f:
                features = [line.strip() for line in f.readlines() if line.strip()]
                cached_features = features
                return jsonify({"features": features})
        except Exception as e:
            print(f"Error reading rc_features.txt: {e}")
    
    # If file doesn't exist or cache is empty, fetch from database
    try:
        conn = connect(
            host='cbdp-impala-prod.muc.infineon.com',
            database="dwhrd_optimard2_hub",
            port=21050,
            user=connection_config['username'],
            password=connection_config['password'],
            auth_mechanism='LDAP',
            use_ssl=True
        )
        
        cursor = conn.cursor()
        cursor.execute("SELECT DISTINCT rc_feature FROM mdl_license_event WHERE rc_feature IS NOT NULL ORDER BY rc_feature")
        features = [row[0] for row in cursor.fetchall() if row[0]]
        
        # Cache to file
        with open('rc_features.txt', 'w', encoding='utf-8') as f:
            for feature in features:
                f.write(f"{feature}\n")
        
        cached_features = features
        
        cursor.close()
        conn.close()
        
        return jsonify({"features": features})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/get-vendors', methods=['GET'])
def get_vendors():
    """Get unique rc_vendor list from database or cache file"""
    global cached_vendors
    
    # Try to read from cache file first
    if os.path.exists('rc_vendors.txt'):
        try:
            with open('rc_vendors.txt', 'r', encoding='utf-8') as f:
                vendors = [line.strip() for line in f.readlines() if line.strip()]
                cached_vendors = vendors
                return jsonify({"vendors": vendors})
        except Exception as e:
            print(f"Error reading rc_vendors.txt: {e}")
    
    # If file doesn't exist or cache is empty, fetch from database
    try:
        conn = connect(
            host='cbdp-impala-prod.muc.infineon.com',
            database="dwhrd_optimard2_hub",
            port=21050,
            user=connection_config['username'],
            password=connection_config['password'],
            auth_mechanism='LDAP',
            use_ssl=True
        )
        
        cursor = conn.cursor()
        cursor.execute("SELECT DISTINCT rc_vendor FROM mdl_license_event WHERE rc_vendor IS NOT NULL ORDER BY rc_vendor")
        vendors = [row[0] for row in cursor.fetchall() if row[0]]
        
        # Cache to file
        with open('rc_vendors.txt', 'w', encoding='utf-8') as f:
            for vendor in vendors:
                f.write(f"{vendor}\n")
        
        cached_vendors = vendors
        
        cursor.close()
        conn.close()
        
        return jsonify({"vendors": vendors})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/refresh-cache', methods=['POST'])
def refresh_cache():
    """Refresh cached features and vendors by deleting cache files and fetching from database"""
    global cached_features, cached_vendors
    
    try:
        # Delete cache files to force refresh from database
        if os.path.exists('rc_features.txt'):
            os.remove('rc_features.txt')
        if os.path.exists('rc_vendors.txt'):
            os.remove('rc_vendors.txt')
            
        # Clear memory cache
        cached_features = []
        cached_vendors = []
        
        return jsonify({"message": "Cache refreshed successfully"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/generate-query', methods=['POST'])
def generate_query():
    """Generate SQL query based on user selections"""
    try:
        data = request.json
        selected_features = data.get('features', [])
        selected_vendors = data.get('vendors', [])
        start_date = data.get('startDate')
        end_date = data.get('endDate')
        
        # Read query template
        if not os.path.exists('query_template.txt'):
            return jsonify({"error": "Query template file not found"}), 500
            
        with open('query_template.txt', 'r', encoding='utf-8') as f:
            query_template = f.read().strip()
        
        if not query_template:
            return jsonify({"error": "Query template is empty"}), 500
        
        # Format features list for SQL IN clause - enclosed by '(' and ')'
        features_str = "('" + "', '".join(selected_features) + "')"
        
        # Format vendors list for SQL IN clause - enclosed by '(' and ')'
        vendors_str = "('" + "', '".join(selected_vendors) + "')"
        
        # Convert dates from YYYY-MM-DD to YYYYMMDD format
        submit_date_start = start_date.replace('-', '')  # YYYYMMDD
        submit_date_end = end_date.replace('-', '')      # YYYYMMDD
        
        # Convert dates to YYYYMM format for month placeholders
        submit_date_month_start = start_date[:7].replace('-', '')  # YYYYMM
        submit_date_month_end = end_date[:7].replace('-', '')      # YYYYMM
        
        # Replace placeholders in query
        query = query_template.format(
            feature_list=features_str,
            rc_vendor_list=vendors_str,
            submit_date_start=submit_date_start,
            submit_date_end=submit_date_end,
            submit_date_month_start=submit_date_month_start,
            submit_date_month_end=submit_date_month_end
        )
        
        # Remove template comments and extra whitespace
        query_lines = [line for line in query.split('\n') if not line.strip().startswith('--') and line.strip()]
        query = '\n'.join(query_lines)

        # print(query)
        
        return jsonify({"query": query, "success": True})
    except KeyError as e:
        return jsonify({"error": f"Missing placeholder in template: {str(e)}"}), 400
    except Exception as e:
        app.logger.error(f"Error generating query: {str(e)}")
        return jsonify({"error": f"Failed to generate query: {str(e)}"}), 500

@app.route('/api/start-processing', methods=['POST'])
def start_processing():
    """Start data processing in background with real-time updates"""
    data = request.json
    
    def process_data():
        global processing_status, progress_details
        
        try:
            query = data.get('query')
            selected_features = data.get('features', [])
            selected_vendors = data.get('vendors', [])
            start_date = data.get('startDate')
            end_date = data.get('endDate')
            database_name = data.get('databaseName')
            table_name = data.get('tableName')
            fetch_batch_size = data.get('fetchBatchSize', 100000)
            insert_batch_size = data.get('insertBatchSize', 10000)
            # thread_count = data.get('threadCount', 8)
            thread_count = data.get('threadCount', multiprocessing.cpu_count() * 2)
            print(f"Thread count = {thread_count}")
            
                # Generate query if not provided (user clicked "Start Processing" directly)
            if not query or query.strip() == '':
                print("No query provided, generating from selections...")
                query = generate_main_query(selected_features, selected_vendors, start_date, end_date)
                # print(f"Generated query: {query}")
            
            # Validate that query exists and is not empty
            if not query or query.strip() == '':
                raise Exception("No valid query generated. Please ensure features, vendors, and dates are selected.")
            
            # Initialize progress
            processing_status = {"status": "connecting", "progress": 5, "message": "Connecting to database..."}
            progress_details = {
                "fetch": {"progress": 0, "message": "Preparing to fetch data..."},
                "process": {"progress": 0, "message": "Waiting for data..."},
                "insert": {"progress": 0, "message": "Waiting for processed data..."}
            }
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            
            # Connect to database
            conn = connect(
                host='cbdp-impala-prod.muc.infineon.com',
                database="dwhrd_optimard2_hub",
                port=21050,
                user=connection_config['username'],
                password=connection_config['password'],
                auth_mechanism='LDAP',
                use_ssl=True
            )
            
            cursor = conn.cursor()
            
            processing_status = {"status": "executing", "progress": 10, "message": "Executing query..."}
            progress_details["fetch"]["message"] = "Executing query..."
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            
            # Execute query
            query_start_time = time.time()
            cursor.execute(query)
            query_end_time = time.time()
            
            processing_status = {"status": "fetching", "progress": 15, "message": "Starting data fetch..."}
            progress_details["fetch"]["progress"] = 10
            progress_details["fetch"]["message"] = "Starting data fetch..."
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            
            # Fetch data in batches with real-time updates
            rows = []
            fetched_count = 0
            batch_count = 0
            
            while True:
                batch = cursor.fetchmany(fetch_batch_size)
                if not batch:
                    break
                rows.extend(batch)
                fetched_count += len(batch)
                batch_count += 1
                
                fetch_progress = min(90, (fetched_count // 1000))
                progress_details["fetch"]["progress"] = fetch_progress
                progress_details["fetch"]["message"] = f"Fetched {fetched_count:,} rows ({batch_count} batches)"
                
                processing_status["progress"] = min(40, 15 + (fetch_progress * 0.25))
                processing_status["message"] = f"Fetched {fetched_count:,} rows..."
                
                socketio.emit('progress_update', {
                    'status': processing_status,
                    'details': progress_details
                })
                time.sleep(0.1)  # Small delay to prevent flooding
            
            cursor.close()
            conn.close()
            
            progress_details["fetch"]["progress"] = 100
            progress_details["fetch"]["message"] = f"Completed: {fetched_count:,} rows fetched"
            progress_details["process"]["message"] = "Starting data processing..."
            processing_status = {"status": "processing", "progress": 45, "message": "Processing data..."}
            
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            
            # Create DataFrame
            data_df = pd.DataFrame(
                columns=['rc_project', 'rc_start', 'rc_end', 'rc_date', 'hour_rc_end', 'minute_rc_end', 'prev_rc_date', 'row_num'],
                data=rows
            )
            
            # Add duration column
            data_df['whole_rc_duration'] = 0
            
            # Progress callback for processing with real-time updates
            def progress_callback(thread_id, processed, total):
                process_progress = int((processed / total) * 100)
                progress_details["process"]["progress"] = process_progress
                progress_details["process"]["message"] = f"Thread {thread_id}: {processed:,}/{total:,} jobs processed"
                
                overall_progress = 45 + int(process_progress * 0.3)  # 45-75% range
                processing_status["progress"] = overall_progress
                processing_status["message"] = f"Processing: {processed:,}/{total:,} jobs"
                
                socketio.emit('progress_update', {
                    'status': processing_status,
                    'details': progress_details
                })
            
            # Process data using parallel processing
            processed_data, checkouts_df = process_data_parallel(data_df, thread_count, progress_callback)
            
            progress_details["process"]["progress"] = 100
            progress_details["process"]["message"] = "Data processing completed"
            progress_details["insert"]["message"] = "Starting database insertion..."
            processing_status = {"status": "saving", "progress": 75, "message": "Saving to database..."}
            
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            
            # Connect to target database for saving
            target_conn = connect(
                host='cbdp-impala-prod.muc.infineon.com',
                database=database_name,
                port=21050,
                user=connection_config['username'],
                password=connection_config['password'],
                auth_mechanism='LDAP',
                use_ssl=True
            )
            
            target_cursor = target_conn.cursor()
            
            # Drop and create table
            target_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
            
            create_table_query = f"""
            CREATE TABLE {table_name} (
              rc_project STRING,
              rc_start STRING,
              rc_end STRING,
              rc_date BIGINT,
              hour_rc_end INT,
              minute_rc_end INT,
              prev_rc_date BIGINT,
              row_num INT,
              whole_rc_duration BIGINT
            )
            """
            target_cursor.execute(create_table_query)
            
            # Insert data in batches with real-time updates using multithreading
            total_rows = len(processed_data)
            
            # Prepare batches for multithreaded insertion
            batch_ranges = []
            for batch_start in range(0, total_rows, insert_batch_size):
                batch_end = min(batch_start + insert_batch_size, total_rows)
                batch_ranges.append((batch_start, batch_end))
            
            def insert_batch_to_db(batch_data_chunk, table_name, thread_id, database_name):
                """Insert a batch of data to database with thread-specific connection"""
                try:
                    # Create thread-specific connection
                    thread_conn = connect(
                        host='cbdp-impala-prod.muc.infineon.com',
                        database=database_name,
                        port=21050,
                        user=connection_config['username'],
                        password=connection_config['password'],
                        auth_mechanism='LDAP',
                        use_ssl=True
                    )
                    thread_cursor = thread_conn.cursor()
                    
                    # Prepare batch values
                    values_list = []
                    for _, row in batch_data_chunk.iterrows():
                        prev_rc_date_val = "NULL" if pd.isna(row['prev_rc_date']) else str(int(row['prev_rc_date']))
                        rc_project_escaped = str(row["rc_project"]).replace("'", "''")
                        
                        value_tuple = f"""(
                            '{rc_project_escaped}',
                            '{row["rc_start"]}',
                            '{row["rc_end"]}',
                            {row["rc_date"]},
                            {row["hour_rc_end"]},
                            {row["minute_rc_end"]},
                            {prev_rc_date_val},
                            {row["row_num"]},
                            {row["whole_rc_duration"]}
                        )"""
                        values_list.append(value_tuple)
                    
                    # Execute batch insert
                    values_str = ",\n        ".join(values_list)
                    batch_insert_query = f"INSERT INTO {table_name} VALUES {values_str}"
                    thread_cursor.execute(batch_insert_query)
                    
                    # Close thread connection
                    thread_cursor.close()
                    thread_conn.close()
                    
                    return len(batch_data_chunk)
                    
                except Exception as e:
                    logging.error(f"Error in insertion thread {thread_id}: {e}")
                    return 0
            
            # Use multithreaded insertion
            with ThreadPoolExecutor(max_workers=min(thread_count, len(batch_ranges))) as executor:
                # Submit all batch insertion tasks
                futures = []
                for i, (batch_start, batch_end) in enumerate(batch_ranges):
                    batch_data = processed_data.iloc[batch_start:batch_end]
                    future = executor.submit(insert_batch_to_db, batch_data, table_name, i+1, database_name)
                    futures.append(future)
                
                # Process results with real-time progress updates
                total_inserted = 0
                completed_batches = 0
                for future in futures:
                    rows_inserted = future.result()
                    total_inserted += rows_inserted
                    completed_batches += 1
                    
                    insert_progress = int((completed_batches / len(batch_ranges)) * 100)
                    progress_details["insert"]["progress"] = insert_progress
                    progress_details["insert"]["message"] = f"Inserted {total_inserted:,}/{total_rows:,} rows ({completed_batches}/{len(batch_ranges)} batches)"
                    
                    overall_progress = 75 + int(insert_progress * 0.2)  # 75-95% range
                    processing_status["progress"] = overall_progress
                    processing_status["message"] = f"Inserting: {total_inserted:,}/{total_rows:,} rows"
                    
                    socketio.emit('progress_update', {
                        'status': processing_status,
                        'details': progress_details
                    })
            
            target_cursor.close()
            target_conn.close()
            
            # Generate Tableau query
            tableau_query = generate_tableau_query_content(database_name, table_name, selected_features, selected_vendors, start_date, end_date)
            
            # Final completion status
            progress_details["insert"]["progress"] = 100
            progress_details["insert"]["message"] = f"Completed: {total_rows:,} rows inserted"
            processing_status = {"status": "completed", "progress": 100, "message": "Processing completed successfully!"}
            
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details,
                'tableauQuery': tableau_query
            })
            
            # Log execution details
            log_execution(query_start_time, query_end_time, len(rows), thread_count, table_name)
            
        except Exception as e:
            processing_status = {"status": "error", "progress": 0, "message": f"Error: {str(e)}"}
            progress_details = {
                "fetch": {"progress": 0, "message": "Failed"},
                "process": {"progress": 0, "message": "Failed"},
                "insert": {"progress": 0, "message": "Failed"}
            }
            socketio.emit('progress_update', {
                'status': processing_status,
                'details': progress_details
            })
            logging.error(f"Processing error: {str(e)}")
    
    # Start processing in background thread
    thread = threading.Thread(target=process_data)
    thread.start()
    
    return jsonify({"message": "Processing started", "success": True})

@app.route('/api/processing-status', methods=['GET'])
def get_processing_status():
    """Get current processing status"""
    return jsonify(processing_status)

@app.route('/api/logs', methods=['GET'])
def get_logs():
    """Get execution logs"""
    try:
        if os.path.exists('execution_logs.json'):
            with open('execution_logs.json', 'r') as f:
                logs = json.load(f)
            return jsonify({"logs": logs})
        else:
            return jsonify({"logs": []})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/tableau-query', methods=['POST'])
def generate_tableau_query():
    """Generate Tableau query for user download"""
    try:
        data = request.json
        database_name = data.get('databaseName')
        table_name = data.get('tableName')
        selected_features = data.get('features', [])
        selected_vendors = data.get('vendors', [])
        start_date = data.get('startDate', '')
        end_date = data.get('endDate', '')
        
        # Read Tableau query template
        with open('tableau_query_template.txt', 'r') as f:
            tableau_template = f.read()
        
        # Format features list for SQL IN clause - enclosed by '(' and ')'
        features_str = "('" + "', '".join(selected_features) + "')"
        
        # Format vendors list for SQL IN clause - enclosed by '(' and ')'
        vendors_str = "('" + "', '".join(selected_vendors) + "')"
        
        # Convert dates from YYYY-MM-DD to YYYYMMDD format if provided
        submit_date_start = start_date.replace('-', '') if start_date else ''
        submit_date_end = end_date.replace('-', '') if end_date else ''
        
        # Create full table name with database
        user_table_name = f"{database_name}.{table_name}"
        
        # Replace placeholders in Tableau query
        tableau_query = tableau_template.format(
            user_table_name=user_table_name,
            submit_date_start=submit_date_start,
            submit_date_end=submit_date_end,
            feature_list=features_str,
            rc_vendor_list=vendors_str
        )
        
        # Remove template comments and extra whitespace
        tableau_lines = [line for line in tableau_query.split('\n') if not line.strip().startswith('--') and line.strip()]
        tableau_query = '\n'.join(tableau_lines)
        
        # Save query to file for download
        filename = f'tableau_query_{datetime.now().strftime("%Y%m%d_%H%M%S")}.sql'
        with open(filename, 'w') as f:
            f.write(tableau_query)
        
        return send_file(filename, as_attachment=True, download_name='tableau_query.sql')
    except Exception as e:
        return jsonify({"error": str(e)}), 500

def generate_main_query(selected_features, selected_vendors, start_date, end_date):
    """Generate main SQL query based on user selections"""
    try:
        # Read query template
        if not os.path.exists('query_template.txt'):
            raise Exception("Query template file not found")
            
        with open('query_template.txt', 'r', encoding='utf-8') as f:
            query_template = f.read().strip()
        
        if not query_template:
            raise Exception("Query template is empty")
        
        # Validation
        if not selected_features:
            raise Exception("Please select at least one feature")
        if not selected_vendors:
            raise Exception("Please select at least one vendor")
        if not start_date or not end_date:
            raise Exception("Please provide both start and end dates")
        
        # Format features list for SQL IN clause - enclosed by '(' and ')'
        features_str = "('" + "', '".join(selected_features) + "')"
        
        # Format vendors list for SQL IN clause - enclosed by '(' and ')'
        vendors_str = "('" + "', '".join(selected_vendors) + "')"
        
        # Convert dates from YYYY-MM-DD to YYYYMMDD format
        submit_date_start = start_date.replace('-', '')  # YYYYMMDD
        submit_date_end = end_date.replace('-', '')      # YYYYMMDD
        
        # Convert dates to YYYYMM format for month placeholders
        submit_date_month_start = start_date[:7].replace('-', '')  # YYYYMM
        submit_date_month_end = end_date[:7].replace('-', '')      # YYYYMM
        
        # Replace placeholders in query
        query = query_template.format(
            feature_list=features_str,
            rc_vendor_list=vendors_str,
            submit_date_start=submit_date_start,
            submit_date_end=submit_date_end,
            submit_date_month_start=submit_date_month_start,
            submit_date_month_end=submit_date_month_end
        )
        
        # Remove template comments and extra whitespace
        query_lines = [line for line in query.split('\n') if not line.strip().startswith('--') and line.strip()]
        query = '\n'.join(query_lines)
        
        return query
    except Exception as e:
        raise Exception(f"Failed to generate query: {str(e)}")

def generate_tableau_query_content(database_name, table_name, selected_features=[], selected_vendors=[], start_date='', end_date=''):
    """Generate Tableau query content with proper placeholder replacement"""
    try:
        # Read Tableau query template
        with open('tableau_query_template.txt', 'r', encoding='utf-8') as f:
            tableau_template = f.read().strip()
        
        if not tableau_template:
            return "-- Tableau query template is empty"
        
        # Create full table name with database
        user_table_name = f"{database_name}.{table_name}"
        
        # Format features and vendors if provided
        features_str = ""
        vendors_str = ""
        submit_date_start = ""
        submit_date_end = ""
        
        if selected_features:
            features_str = "('" + "', '".join(selected_features) + "')"
        
        if selected_vendors:
            vendors_str = "('" + "', '".join(selected_vendors) + "')"
            
        if start_date:
            submit_date_start = start_date.replace('-', '')
            
        if end_date:
            submit_date_end = end_date.replace('-', '')
        
        # Replace placeholders in Tableau query
        tableau_query = tableau_template.format(
            user_table_name=user_table_name,
            submit_date_start=submit_date_start,
            submit_date_end=submit_date_end,
            feature_list=features_str,
            rc_vendor_list=vendors_str
        )
        
        return tableau_query
    except Exception as e:
        return f"-- Error generating Tableau query: {str(e)}"

def log_execution(query_start, query_end, rows_count, thread_count, table_name):
    """Log execution details to JSON file"""
    log_entry = {
        'timestamp': datetime.now().isoformat(),
        'query_execution_time': round(query_end - query_start, 2),
        'rows_processed': rows_count,
        'thread_count': thread_count,
        'table_name': table_name,
        'processing_duration': 0  # Will be calculated during processing
    }
    
    logs = []
    if os.path.exists('execution_logs.json'):
        with open('execution_logs.json', 'r') as f:
            logs = json.load(f)
    
    logs.append(log_entry)
    
    # Keep only last 50 logs
    if len(logs) > 50:
        logs = logs[-50:]
    
    with open('execution_logs.json', 'w') as f:
        json.dump(logs, f, indent=2)

if __name__ == '__main__':
    socketio.run(app, host="0.0.0.0", debug=True, port=5000) 