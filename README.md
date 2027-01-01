# Προχωρημένα Θέματα Βάσεων Δεδομένων — Εργασία 2026–27

Υλοποίηση Spark SQL / PySpark DataFrame σε standalone cluster. Περιβάλλον και προετοιμασία δεδομένων (Stage 0), Queries 1–6, μετρήσεις και συμπιεσμένα Spark event logs.

## Project Authors

- [@vasileioskalavrytinos](https://github.com/vasileioskalavrytinos)
- [@Christoskal7](https://github.com/Christoskal7)

## Δομή

- `stage0_yelp/`, `stage0_finish/`: ρητά schemas, μετατροπές Parquet, προετοιμασία GloVe / ACS, benchmark Stage 0.
- `query1/` … `query6/`: ο ακριβής εκτελεσμένος κώδικας, scripts spark-submit, έλεγχοι ορθότητας και README ανά ερώτημα.
- `evidence/stage0/`, `evidence/query1/` … `evidence/query6/`: πραγματικές έξοδοι CSV, JSON, formatted explain στα logs, φυσικά πλάνα, μετρήσεις και audits. Τα αποτελέσματα είναι χωριστά από τον κώδικα ώστε να μη χρησιμοποιηθούν από λάθος σε νέα εκτέλεση.
- `event_logs/`: συμπιεσμένα event logs και manifests για 79 εφαρμογές. Όλα επαληθεύτηκαν ότι έχουν ApplicationEnd. Δεν περιλαμβάνονται raw datasets.

## Περιβάλλον και αναπαραγωγή

Spark 4.2.1, Java 17, Python 3.14.4, Ubuntu 26.04.1 LTS σε WSL2. Master `spark://127.0.0.1:7077`, ένας worker. Stage 0: 6 worker cores/6 GiB, 1 executor 2 cores/2 GiB. Queries 1–6: WSL memory=13GB, processors=8, swap=4GB, worker 8 cores/10 GiB, driver 2 GiB, executor allocations όπως ορίζονται στα scripts. AQE ενεργό εκτός από το ελεγχόμενο AQE-off πείραμα. Για την αλλαγή WSL υπάρχει το `query1/configure_wsl.py`, προσαρμοσμένο στο αρχικό Windows account path· ελέγξτε το πριν το εκτελέσετε. Απαιτείται επανεκκίνηση WSL μετά από αυτή την αλλαγή.

Τα scripts πρέπει να εκτελούνται σε Linux/WSL με `spark-submit`, τα Spark sbin scripts και JDK στο PATH. Για τον History Server:
```bash
mkdir -p ~/spark-events
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$HOME/spark-events"
start-history-server.sh
```
Αρχικά δεδομένα Yelp JSON στον `~/yelp_data/` (business, review, user με τα αρχικά ονόματα), `acs_zcta.csv` και προαιρετικά `glove.6B.zip` ή `glove.6B.100d.txt` σε φάκελο εργασίας. Διατίθενται από τις πηγές της εκφώνησης, όχι από αυτό το αποθετήριο. Ο κώδικας GloVe δέχεται το πραγματικό αρχείο 400.001 εγγραφών που χρησιμοποιήθηκε. Οι μετατροπές γράφουν στο `~/yelp_data/parquet_explicit/`.

Για πλήρη νέα εκτέλεση, αντιγράψτε τους φακέλους κώδικα σε **καινούργιο ή ελεγμένο** Linux home/workspace. Τα scripts Stage 0 αναμένουν `~/stage0_yelp` και `~/stage0_finish`, ενώ οι υπόλοιποι φάκελοι μπορούν να βρίσκονται οπουδήποτε. Μη διαγράφετε τα αρχικά αποτελέσματα ή Parquet. Εκτέλεση Stage 0 σε περιβάλλον με τα παραπάνω δεδομένα και χωρίς προηγούμενη conflicting μετατροπή:
```bash
# Από τη ρίζα του cloned repository, σε περιβάλλον χωρίς υπάρχοντες φακέλους:
cp -r stage0_yelp stage0_finish "$HOME/"
bash "$HOME/stage0_yelp/run_stage0_yelp.sh"
bash "$HOME/stage0_finish/run_stage0_finish.sh" "/absolute/path/to/course_folder"
```
Για κάθε query (απαιτούμενη WSL/worker ρύθμιση πριν το Q1):
```bash
bash query1/run_query1.sh "/absolute/path/to/course_folder"
bash query2/run_query2.sh "/absolute/path/to/course_folder"
bash query3/run_query3.sh "/absolute/path/to/course_folder"
bash query4/run_query4.sh "/absolute/path/to/course_folder"
bash query5/run_query5.sh "/absolute/path/to/course_folder"
bash query6/run_query6.sh "/absolute/path/to/course_folder"
```
Οι μετρήσεις γίνονται σε νέα Spark applications, χωρίς caching εκτός Q1. Τα scripts χρησιμοποιούν υπάρχοντα επιτυχημένα αποτελέσματα στον δικό τους `results/` σε περίπτωση διακοπής, επομένως για νέες μετρήσεις χρησιμοποιήστε καθαρό αντίγραφο. Οι αρχικές πραγματικές μετρήσεις παραμένουν στο `evidence/`.

## Προβολή των καταγεγραμμένων event logs

Τα logs είναι στους φακέλους `event_logs/<stage-or-query>/eventlog_v2_...`. Για offline προβολή αντιγράψτε τους φακέλους eventlog_v2 σε έναν χωριστό φάκελο και ρυθμίστε το spark.history.fs.logDirectory σε αυτόν. Δεν απαιτείται επανεκτέλεση. Τα logs διατηρούν τα πραγματικά αναγνωριστικά εφαρμογών και τοπικές διαδρομές του περιβάλλοντος εκτέλεσης.

## Αποτελέσματα

- `evidence/stage0/yelp/avg_stars_by_year.csv`, `benchmark_summary.csv`
- `evidence/query1/q1a.csv`, `q1b.csv`
- `evidence/query2/q2.csv`
- `evidence/query3/q3.csv`
- `evidence/query4/q4.csv`
- `evidence/query5/q5_zip.csv`, `q5_correlations.csv`, `q5_top10.csv`, `q5_bottom10.csv`, `q5_audit.json`
- `evidence/query6/q6_words.csv`, `q6_categories.csv`, `q6_category_coverage.csv`, `q6_audit.json`

Κάθε query έχει επιπλέον `benchmark_summary.csv` και JSON ανά εκτέλεση με μετρήσεις σταδίων. Τα full results και event logs συνοδεύουν την αναφορά. Δεν απαιτείται να συμπεριληφθούν τα δεδομένα Yelp, ACS ή GloVe στο Git.
