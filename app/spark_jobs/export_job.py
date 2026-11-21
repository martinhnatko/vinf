def export_for_lucene(spark, app_dir):
    input_path = app_dir / "data/spark/enriched_movies"
    output_path = app_dir / "data/spark/lucene_input"

    #export one JSON object per line so the PyLucene container needs no Spark
    movies = spark.read.parquet(str(input_path))
    writer = movies.write.mode("overwrite")
    writer.json(str(output_path))
    print(f"[DONE] Lucene input -> {output_path}")
