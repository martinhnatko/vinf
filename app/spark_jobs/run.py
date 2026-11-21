import argparse #choose the processing step

from common import APP_DIR, read_config, start_spark
from export_job import export_for_lucene
from join_job import join_movies
from rt_job import check_movies, extract_rt
from wiki_job import check_wiki, extract_wiki


STEPS = ["check", "rt", "wiki", "wiki-movies", "join", "lucene-export"]


def main():
    #choose the processing step, check is the default
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=STEPS, nargs="?", default="check")
    parser.add_argument(
        "--wiki-file",
        help="Process only this one dump file instead of all downloaded parts."
    )
    args = parser.parse_args()

    config = read_config()
    spark = start_spark()

    try:
        if args.step == "rt":
            extract_rt(spark, APP_DIR, config)
        elif args.step == "wiki":
            check_wiki(spark, APP_DIR, config, args.wiki_file)
        elif args.step == "wiki-movies":
            extract_wiki(spark, APP_DIR, config, args.wiki_file)
        elif args.step == "join":
            join_movies(spark, APP_DIR)
        elif args.step == "lucene-export":
            export_for_lucene(spark, APP_DIR)
        else:
            check_movies(spark, APP_DIR, config)
    finally:
        #stop Spark and release its resources, even if processing fails
        spark.stop()


if __name__ == "__main__":
    main()
