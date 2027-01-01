Advanced DB Query 1
1. Run configure_wsl.py once, then wsl --shutdown from Windows PowerShell and open Ubuntu again.
   Close other heavy applications. Existing .wslconfig settings are preserved except WSL2 memory, processors, swap;
   if there was a config it is backed up as .wslconfig.advdb.bak. Restore the backup or remove the newly created file after the coursework if desired.
2. Run bash run_query1.sh COURSE_FOLDER from Ubuntu. Reconfigures Spark worker, then executes
   12 fresh benchmark apps (2 APIs x 2 cache modes x 3 repetitions) and a single qualitative full-table cache probe.
   Each app uses 4 x (1 core, 2 GiB) executors and a 2 GiB driver. Checks executor registration.
   No-cache and cache versions execute Q1a and Q1b sequentially. Filtered cache includes all original columns.
   Cache is lazy; Q1a timing includes cache construction; total is the sum of collect wall-clock times.
   Spark Storage tab metrics are captured via its REST API after Q1b. Full-table cache uses noop write, so all columns are materialized.
   Full cache is not a comparative timing benchmark. Its failure or timeout is retained as evidence.
3. Upload query1_results.zip from the Windows course folder. Raw data is not included.
   Labels: short (<250), medium (250–749), long (750–1999), very_long (>=2000).
   Percentages are relative to the eligible reviews of each year (2015–2021, useful>=1).
