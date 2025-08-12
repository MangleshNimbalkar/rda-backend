from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import datetime

def process_job_chunk_optimized(job_chunk_with_indices, data_df, thread_id, progress_callback=None):
    """Process a chunk of jobs with pre-calculated indices and return the results with progress tracking"""
    chunk_results = []
    chunk_checkouts = []
    
    total_jobs = len(job_chunk_with_indices)
    processed_jobs = 0
    
    for job, start_idx, end_idx in job_chunk_with_indices:
        # Get job data directly using indices - no filtering needed!
        df = data_df.iloc[start_idx:end_idx+1].copy()
        checkout_intervals = []
        
        checkout = datetime.datetime.strptime(str(df.iloc[0]["rc_start"]), '%Y-%m-%d %H:%M:%S')
        checkin = datetime.datetime.strptime(str(df.iloc[0]["rc_end"]), '%Y-%m-%d %H:%M:%S')
        checkout_date = datetime.datetime.strptime(str(df.iloc[0]['rc_date']), '%Y%m%d')

        for i in range(1, len(df)):
            row_checkout_date = datetime.datetime.strptime(str(df.iloc[i]['rc_date']), '%Y%m%d')
            row_checkout = datetime.datetime.strptime(str(df.iloc[i]["rc_start"]), '%Y-%m-%d %H:%M:%S')
            row_checkin = datetime.datetime.strptime(str(df.iloc[i]["rc_end"]), '%Y-%m-%d %H:%M:%S')
            
            if checkin.hour >= 23 and checkin.minute < 30 and (row_checkout_date - checkout_date).days == 1:
                checkin = row_checkin
            elif row_checkout > checkin:
                checkout_intervals.append([checkout, checkin])
                checkout = row_checkout
                checkin = row_checkin
            elif row_checkout <= checkin:
                checkin = row_checkin

        checkout_intervals.append([checkout, checkin])

        whole_rc_duration = 0
        rc_starts = []
        rc_ends = []
        for interval in checkout_intervals:
            whole_rc_duration += (interval[1] - interval[0]).total_seconds()
            rc_starts.append(interval[0].strftime("%Y-%m-%d %H:%M:%S"))
            rc_ends.append(interval[1].strftime("%Y-%m-%d %H:%M:%S"))

        temp_df = pd.DataFrame({"rc_project": job, "rc_start": rc_starts, "rc_end": rc_ends})
        chunk_checkouts.append(temp_df)
        
        # Store job result with indices for direct assignment later
        chunk_results.append((job, whole_rc_duration, start_idx, end_idx))
        
        processed_jobs += 1
        if progress_callback:
            progress_callback(thread_id, processed_jobs, total_jobs)
    
    return chunk_results, chunk_checkouts

def split_jobs_with_boundaries(jobs_list, job_boundaries_dict, num_threads):
    """Split jobs into chunks with their dataframe boundaries, ensuring even distribution"""
    job_chunks_with_indices = [[] for _ in range(num_threads)]
    
    # Calculate approximate jobs per thread
    jobs_per_thread = len(jobs_list) // num_threads
    remainder = len(jobs_list) % num_threads
    
    job_idx = 0
    for thread_idx in range(num_threads):
        # Some threads get one extra job if there's a remainder
        jobs_for_this_thread = jobs_per_thread + (1 if thread_idx < remainder else 0)
        
        for _ in range(jobs_for_this_thread):
            if job_idx < len(jobs_list):
                job = jobs_list[job_idx]
                start_idx, end_idx = job_boundaries_dict[job]
                job_chunks_with_indices[thread_idx].append((job, start_idx, end_idx))
                job_idx += 1
    
    return job_chunks_with_indices

def process_data_parallel(data, thread_count=8, progress_callback=None):
    """Main function to process data in parallel"""
    
    # Get unique jobs and their start/end indices in the dataframe
    jobs = data['rc_project'].unique()
    
    # Find start and end indices for each job in the sorted dataframe
    job_boundaries = {}
    current_job = None
    start_idx = 0

    for idx, row in data.iterrows():
        if row['rc_project'] != current_job:
            if current_job is not None:
                job_boundaries[current_job] = (start_idx, idx - 1)
            current_job = row['rc_project']
            start_idx = idx

    # Don't forget the last job
    if current_job is not None:
        job_boundaries[current_job] = (start_idx, len(data) - 1)

    job_chunks_with_indices = split_jobs_with_boundaries(jobs, job_boundaries, thread_count)
    
    checkouts_df = pd.DataFrame(columns=["rc_project", "rc_start", "rc_end"])
    
    # Use ThreadPoolExecutor for parallel processing
    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        # Submit jobs with thread IDs for progress tracking
        futures = [executor.submit(process_job_chunk_optimized, job_chunk, data, i+1, progress_callback) 
                  for i, job_chunk in enumerate(job_chunks_with_indices)]
        
        all_results = []
        all_checkouts = []
        
        # Wait for all threads to complete
        for future in futures:
            chunk_results, chunk_checkouts = future.result()
            all_results.extend(chunk_results)
            all_checkouts.extend(chunk_checkouts)
        
        # Combine all checkout DataFrames
        if all_checkouts:
            checkouts_df = pd.concat(all_checkouts, ignore_index=True)
        
        # Update the main data DataFrame with durations using direct index assignment
        for job, whole_rc_duration, start_idx, end_idx in all_results:
            # Direct assignment using indices - no search needed!
            data.iloc[start_idx:end_idx+1, data.columns.get_loc('whole_rc_duration')] = whole_rc_duration
    
    return data, checkouts_df