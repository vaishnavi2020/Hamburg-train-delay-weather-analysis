# AI Tool Usage Log

Per the assignment instructions: *"If a ChatGPT or a similar (code) generating tool was used
during project development, include the prompts in a separate file, as a text."*

**Tool used:** Claude (Anthropic), web-based chat interface, model Claude Sonnet 4.6.

**Scope of use:** Architecture planning, dataset research and selection, notebook/code
scaffolding (Bronze/Silver/Gold notebooks, SQL dashboard queries), API authentication
research, and documentation drafting. All generated code was reviewed and run by the student
on the actual Databricks Free Edition environment; the student created the catalog, schemas,
API application, and notebook structure independently as the project progressed.

---

## Prompt Log (chronological, paraphrased where lengthy)

1. **Initial prompt:** Provided the full Final Project instructions (combine two diverse data
   sources for two business objectives, Medallion architecture on Databricks, dashboard, cite
   sources, no data generation except based on the source dataset, submit code/screenshots,
   test via new data added to a source, deadline Monday 22.06.2026).

2. Iterative dataset exploration: student asked for a unique supply-chain dataset
   (master's-level), then pivoted to wanting a Hamburg-specific, everyday-problem dataset
   given living in Hamburg. Assistant researched Hamburg open data options (Transparenzportal,
   StadtRAD, DWD, DB Timetables API) and the student selected public transport delays +
   weather.

3. Given deadline pressure, assistant initially suggested a lower-friction fallback
   (Online Retail II + Open-Meteo), but the student proceeded independently to sign up for
   the DB API Marketplace, created an application, and obtained working credentials faster
   than expected — at which point the student and assistant agreed to proceed with the
   original DB Timetables API + weather data plan instead.

4. Assistant verified the DB Timetables API authentication headers (`DB-Client-Id` /
   `DB-Api-Key`) and Hamburg Hbf's EVA number via web research, then began building the
   Bronze/Silver/Gold notebook structure.

5. Student independently created the Databricks catalog `hamburg_railway_weather` with
   bronze/silver/gold schemas, and built out 6 notebooks
   (`01_bronze_api_ingestion_hamburg`, `02_bronze_weather_ingestion`,
   `03_silver_train_transformation`, `04_silver_weather_transformation`,
   `05_gold_weather_train_analysis`, `06_dashboard_queries`), switching the weather source
   from DWD's raw ZIP files to Meteostat's simpler CSV bulk-data interface (same underlying
   Hamburg-Fuhlsbüttel/Hamburg Airport station, ID 01975 / Meteostat ID 10147).

6. **Final prompt in this phase:** "i subcribed the api key from hochbahn timetables and im
   using csv [meteostat.net link] from here for 01-01-2025 to current now can u give me
   codes for all the files and correct api to use" — shared screenshots of the Timetables
   API explorer (confirming `/plan`, `/fchg`, `/rchg`, `/station` endpoints), the existing
   workspace notebook listing, and the Unity Catalog schema structure already built.

7. Assistant verified the Meteostat bulk data endpoint (`https://data.meteostat.net/hourly/
   {year}/{station}.csv.gz`, no API key required) and the Hamburg Airport station ID (10147,
   matching DWD national ID 01975) via web research, confirmed the student's Databricks
   Free Edition / Unity Catalog setup, then reviewed and refined the 6 notebooks to match
   the student's actual built structure — fixing a bug in the weather Silver notebook where
   a Python `None` was passed to `.withColumn()` instead of a proper null `Column` literal,
   and verifying full table-name consistency across the Bronze → Silver → Gold chain.

---

## Notes on independent verification

All dataset and API claims (citations, licenses, endpoint structures, authentication header
names, station IDs) were verified by the assistant via live web search and cited inline
during the conversation, rather than relying solely on the model's training data, given the
academic citation requirement and the technical precision needed for working API calls.

**Security note:** during development, the student shared screenshots containing live API
credentials (DB Client ID and Client Secret) in the chat interface. The assistant flagged
this and recommended the student regenerate the Client Secret via the DB API Marketplace
after testing/grading is complete, since credentials shared in a chat transcript should not
be treated as permanently confidential.
