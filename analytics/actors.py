from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast, col
from pyspark.sql.window import Window


def top_10_richest_actors(
        payment_df: DataFrame,
        rental_df: DataFrame,
        inventory_df: DataFrame,
        film_actor_df: DataFrame,
        actor_names_df:DataFrame,
)->DataFrame:
    """
    Outputs the 10 actors whose movies rented the most, sorted in descending order.

    :param payment_df:payment records
    :param rental_df:rental records
    :param inventory_df:inventory records
    :param film_actor_df:Film-to-actor records
    :param actor_names_df:actor metadata
    :return:df with "actor_id", "first_name", "last_name", and "rent_amount"
    """
    joined_pay_rent_df = (rental_df.select("rental_id","inventory_id")
                          .join(payment_df.select("rental_id","amount"),
                                on='rental_id', how="inner")
                          .join(broadcast(inventory_df.select("inventory_id","film_id")),
                                on ='inventory_id',how="inner")
                          .join(broadcast(film_actor_df.select('film_id','actor_id')),
                                on ='film_id',how="inner")
                                )
    payments_grouped_by_actors = (joined_pay_rent_df.groupBy("actor_id")
                                  .agg(F.sum("amount").alias("rent_amount")))

    top_actor_ids = (payments_grouped_by_actors.select("actor_id","rent_amount")
                                  .orderBy(col("rent_amount").desc()).limit(10))

    return (actor_names_df.select("actor_id","first_name","last_name")
            .join(broadcast(top_actor_ids),
                  on ='actor_id',how="inner").orderBy(col("rent_amount").desc()))


def top_3_children_actors(
        film_category_df: DataFrame,
        category_df: DataFrame,
        film_actor_df: DataFrame,
        actor_df: DataFrame,
)->DataFrame:
    """
    Outputs the top 3 actors who have appeared most in movies in the “Children” category.
    If several actors have the same number of movies, output all of them.

    :param film_category_df: film-category records
    :param category_df: category table
    :param film_actor_df:film-actor table
    :param actor_df:actor table
    :return:df with "actor_id", "first_name", "last_name", and "child_film_count"
    """
    children_movies = category_df.filter(category_df["name"] == "Children")
    category_actor = (film_category_df.select("film_id","category_id")
                          .join(broadcast(children_movies),
                                on = 'category_id',how='inner')
                          .join(film_actor_df.select('film_id','actor_id'),
                                on = 'film_id',how='inner')
                          )
    grouped_by_movies = (category_actor.groupBy("actor_id")
                         .agg(F.count("film_id")
                         .alias("child_film_count"))
                         )
    window_spec = Window.orderBy(col("child_film_count").desc())

    tab_with_rank = grouped_by_movies.withColumn("rank", F.dense_rank().over(window_spec))

    pre_final_table = tab_with_rank.filter(tab_with_rank["rank"] <= 3)

    final_table = (actor_df.select('actor_id', 'first_name', 'last_name')
                   .join(broadcast(pre_final_table), on='actor_id', how='inner'))

    return final_table.orderBy(col("rank"), col("actor_id")
                        ).select('actor_id', 'first_name', 'last_name', 'child_film_count')

