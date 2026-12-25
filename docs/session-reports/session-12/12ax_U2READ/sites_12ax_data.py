"""12ax-U2READ 2b: CC's judgements, as data; sites_12ax.py finds every quoted line at HEAD and proves no def is missed.
Each entry: (file, def, quoted line, what). A quoted line is matched whole after stripping."""
PP, DB = "engine/parsers/pdf_parser.py", "engine/core/database.py"
VD, DL = "engine/acquisition/verify_downloads.py", "engine/acquisition/download.py"
QC, QH, QI = (f"engine/acquisition/pdf_quality_{x}.py" for x in ("check", "html", "import"))
ML, PE, AD = "engine/acquisition/manual_list.py", "scripts/parse_expanded_corpus.py", "scripts/advance_to_pdf_acquired.py"
FA, CE, SW = "engine/adjudication/ft_screening_adjudicator.py", "analysis/provenance/census.py", "analysis/eval/parse01/sweep.py"
M17, M04 = "engine/migrations/017_seed_event_store.py", "engine/migrations/004_pdf_quality_check.py"
HASH = [
 ("full_text_assets.pdf_hash", "WRITES", PP, "parse_pdf", "(paper_id, pdf_path, pdf_hash, parsed_text_path, parsed_text_version,", "a new row, once a parse is accepted: the bytes of the file at pdf_path, by compute_pdf_hash (SHA-256), read at the start of the call"),
 ("full_text_assets.pdf_hash", "WRITES", AD, "main", '"""INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash)', "a new row, when a paper is advanced to PDF_ACQUIRED: the bytes of the file {id}.pdf, by the script's own sha256_file (SHA-256). It selects status 'SCREENED_IN', which migration 002 renamed away"),
 ("full_text_assets.pdf_hash", "READS", PP, "parse_pdf", '"WHERE paper_id = ? AND pdf_hash = ? ORDER BY parsed_text_version DESC LIMIT 1",', "the short-circuit: any row of the paper that holds the file's hash ends the call as already parsed, whether or not that row has a parsed text"),
 ("papers.pdf_content_hash", "WRITES", PP, "parse_pdf", '"UPDATE papers SET pdf_content_hash = ? WHERE id = ?",', "the same value as the new asset row's pdf_hash, in the same transaction"),
 ("papers.pdf_content_hash", "READS", PP, "verify_hashes", '"""SELECT p.id, p.pdf_content_hash, p.pdf_local_path,', "compared with a hash made now of one file of the paper; a difference is returned, nothing is written"),
 ("parse_attempts.pdf_hash", "WRITES", PP, "_insert_attempts", "(paper_id, pdf_hash, parsed_text_version, attempt_index,", "one row for each parser tried, with the hash parse_pdf made at its start; written for a failed parse too (_commit_attempts)"),
]
READ = [
 ("asset rows", PP, "parse_pdf", '"WHERE paper_id = ? AND pdf_hash = ? ORDER BY parsed_text_version DESC LIMIT 1",', "NEWEST by parsed_text_version, among the rows that hold the file's hash", "skips the parse and returns that row's version and parser"),
 ("asset rows", PP, "parse_all_pdfs", '"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1",', "NEWEST by id", "takes its path as the file to parse, if that file is there"),
 ("pdf_local_path", PP, "parse_all_pdfs", '"SELECT pdf_local_path FROM papers WHERE id = ?", (pid,),', "the paper's one value", "used only when the newest asset row gives no file; after it, a search of the folder by id"),
 ("asset rows", PP, "reparse_papers", '"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? "', "NEWEST by id", "takes its path, or that name in pdfs/, as the file to parse again; pdf_local_path is not looked at"),
 ("asset rows, pdf_local_path", PP, "verify_hashes", "LEFT JOIN full_text_assets fta ON fta.paper_id = p.id", "FIRST-MET", "takes that row's path, else pdf_local_path, and compares that file's hash with papers.pdf_content_hash"),
 ("pdf_local_path", VD, "verify_downloads", "download_status, pdf_local_path", "the paper's one value", "handed to _choose_recorded when a paper has two or more valid files: the stored one is kept"),
 ("asset rows", VD, "verify_downloads", '"SELECT id FROM full_text_assets WHERE paper_id = ?",', "FIRST-MET", "only whether the paper has a row; then every row is updated, or one is added"),
 ("asset rows, pdf_local_path, status", QC, "_get_papers_to_check", "COALESCE(ft.pdf_path, p.pdf_local_path) AS pdf_path", "EVERY", "one result for each row, so a paper with several is checked once for each; a paper at AI_CHECKED or HUMAN_CONFIRMED is left out"),
 ("status", QC, "run_quality_check", "AND pdf_quality_check_status IS NOT 'HUMAN_CONFIRMED'\"\"\",", "the paper's one value", "does not overwrite a confirmation made during the run"),
 ("asset rows, pdf_local_path", QH, "_query_section1", "AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL", "EVERY", "lists a paper for each row with no path, where pdf_local_path is NULL too"),
 ("asset rows, pdf_local_path", QH, "_query_acquisition_papers", "AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL", "EVERY", "the same, for the acquisition page"),
 ("status", QH, "_query_section2", "WHERE p.pdf_quality_check_status = 'AI_CHECKED'", "the paper's one value", "lists the flagged papers a person has still to decide"),
 ("status", QH, "_query_section3", "WHERE p.pdf_quality_check_status IN ('AI_CHECKED', 'HUMAN_CONFIRMED')", "the paper's one value", "lists the papers that need no action"),
 ("status", QH, "_query_finalized", "WHERE pdf_quality_check_status = 'HUMAN_CONFIRMED'", "the paper's one value", "counts the flagged papers a person confirmed"),
 ("status", QI, "import_dispositions", "\"SELECT id FROM papers WHERE pdf_quality_check_status = 'HUMAN_CONFIRMED'\"", "the paper's one value", "a paper already confirmed is skipped, whatever the file of decisions says of it"),
 ("pdf_local_path", ML, "generate_manual_list", 'if p["pdf_local_path"]:', "the paper's one value", "a paper with a PDF there is left off the list to fetch by hand"),
 ("pdf_local_path", DL, "download_papers", 'f"""SELECT id, doi, title, pdf_url, download_status, pdf_local_path', "the paper's one value", "selected twice and not used after"),
 ("asset rows, pdf_local_path, status", PE, "_main_locked", "COALESCE(ft.pdf_path, p.pdf_local_path) AS pdf_path,", "EVERY", "one result for each row with no parsed text, of a paper at ABSTRACT_SCREENED_IN and HUMAN_CONFIRMED; moves it to PDF_ACQUIRED"),
 ("asset rows", FA, "_collect_ft_flagged", '"SELECT parsed_text_path FROM full_text_assets WHERE paper_id = ? "', "NEWEST by id", "shows the first 500 characters of its parsed text; a row with none gives an empty excerpt"),
 ("asset rows", CE, "load_parser_tiers", "ON m.paper_id = f.paper_id AND m.mv = f.parsed_text_version\"\"\"", "NEWEST by parsed_text_version", "takes its parser_used; of rows that tie, the last met"),
 ("asset rows", SW, "main", '"SELECT paper_id, pdf_path FROM full_text_assets WHERE pdf_path IS NOT NULL")}', "FIRST-MET (no order; the dictionary keeps the last met)", "takes its path as the paper's PDF"),
 ("asset rows", M17, "parsed_text_rows", '"FROM full_text_assets f JOIN papers p ON p.id = f.paper_id "', "EVERY", "one parsed_text_refs row for each row with a parsed text; an applied migration"),
 ("whole papers rows", DB, "ReviewDatabase.get_papers_by_status", '"SELECT * FROM papers WHERE status = ?", (status,)', "the paper's one value", "hands out whole rows; no caller names the two columns on one"),
 ("whole papers rows", "engine/exporters/evidence_table.py", "_build_evidence_rows", 'f"SELECT * FROM papers WHERE id IN ({marks}) ORDER BY id", paper_ids', "the paper's one value", "whole rows; neither column is named"),
 ("whole papers rows", "engine/exporters/docx_export.py", "export_evidence_docx", 'f"SELECT * FROM papers WHERE id IN ({marks}) ORDER BY id", paper_ids', "the paper's one value", "whole rows; neither column is named"),
]
WRITE = [
 ("full_text_assets.pdf_path", PP, "parse_pdf", '"""INSERT INTO full_text_assets', "an accepted parse", "one new row", "the hash, the parsed text's path and version, the parser, a time (parsed_at)"),
 ("full_text_assets.pdf_path", VD, "verify_downloads", '"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",', "a run without --dry-run that records a file for a paper with a row", "EVERY row of the paper", "nothing: the row's hash, parsed text and time stay"),
 ("full_text_assets.pdf_path", VD, "verify_downloads", '"""INSERT INTO full_text_assets (paper_id, pdf_path)', "the same, for a paper with no row", "one new row", "nothing: the hash is left NULL"),
 ("full_text_assets.pdf_path", AD, "main", '"""INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash)', "a paper at 'SCREENED_IN' whose {id}.pdf is there", "one new row", "the hash"),
 ("papers.pdf_local_path", VD, "verify_downloads", "pdf_local_path = ?,", "a run without --dry-run that records a file for the paper", "the paper's row", "download_status 'success' and a time (acquisition_date), both written on every run, changed or not"),
 ("papers.pdf_local_path", DL, "download_papers", "pdf_local_path = ?, acquisition_date = ?", "a download that succeeds, or a valid {id}.pdf already there, for a paper not at download_status 'success' (two statements)", "the paper's row; no asset row", "download_status 'success' and a time (acquisition_date)"),
 ("papers.pdf_quality_check_status", QC, "run_quality_check", "pdf_quality_check_status = 'AI_CHECKED'", "the model has classed the first page, and the run is not a dry run", "the paper's row, unless a person has confirmed it", "the language, the content type and the confidence; no time, no hash, no path"),
 ("papers.pdf_quality_check_status", QI, "import_dispositions", "\"UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?\",", "a person's PROCEED in an imported file of decisions", "the paper's row", "nothing"),
]
OTHER = {  # places whose strings name a table or column of T2 to T4 and that neither read nor write one
 (DB, "<module>"): "the CREATE and ALTER statements: columns made, no value written",
 (M04, "<module>"): "the migration that added the status column; no value written",
 (QC, "<module>"): "the module's docstring", (QI, "<module>"): "the module's docstring", (AD, "<module>"): "the module's docstring",
 ("analysis/eval/screen2f_export.py", "<module>"): "the module's docstring, which names the engine's whole-row query",
 ("engine/adjudication/import_extraction_entry.py", "<module>"): "the docstring names parsed_text_refs.source_full_text_assets_id",
 ("engine/migrations/016_event_store.py", "schema_sql"): "creates parsed_text_refs, whose column source_full_text_assets_id holds an asset row's id",
 ("engine/migrations/021_parsed_text_sha256.py", "<module>"): "column names of parsed_text_refs",
 ("engine/migrations/021_parsed_text_sha256.py", "table_sql"): "rebuilds parsed_text_refs", ("engine/migrations/021_parsed_text_sha256.py", "_compute_rows"): "reads parsed_text_refs",
 (M17, "build_seed"): "writes parsed_text_refs.source_full_text_assets_id", ("engine/core/parsed_text.py", "record_parsed_text"): "writes parsed_text_refs.source_full_text_assets_id",
}
