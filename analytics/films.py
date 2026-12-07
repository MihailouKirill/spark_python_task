from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast, col


def number_of_movies_in_each_category(
        film_category_df: DataFrame,
        category_df: DataFrame,
        )->DataFrame:
    """
    Outputs the number of movies in each category, sorted in descending order.

    :param film_category_df: film-category table
    :param category_df:category table
    :return:df with "category" and "count" columns ordered by "count" desc
    """

    joined_df = film_category_df.join(
        broadcast(category_df),
        on ='category_id',
        how = "inner")
    return ( joined_df.groupBy(col("name").alias("category"))
             .count()
             .orderBy(col("count").desc())
    )

def highest_payed_category(
        payment_df: DataFrame,
        rental_df: DataFrame,
        inventory_df: DataFrame,
        film_category_df: DataFrame,
        category_df: DataFrame,
)->DataFrame:
    """
    Output the category of movies on which the most money was spent.

    :param payment_df:payment table
    :param rental_df:rental table
    :param inventory_df:inventory table
    :param film_category_df:film-category table
    :param category_df:category table
    :return:single-row df with "category_id", "name", and "rent_amount"
    """

    joined_payment_df = (rental_df.select("rental_id","inventory_id")
                         .join(payment_df.select("rental_id", "amount"),
                               on = "rental_id", how = "inner")
                         .join(broadcast(inventory_df.select("inventory_id", "film_id")),
                               on = "inventory_id", how = "inner")
                         .join(broadcast(film_category_df.select("film_id","category_id")),
                               on = "film_id", how = "inner")
                         )
    payment_grouped_by_category = (joined_payment_df.groupBy("category_id")
                                   .agg(F.sum("amount")
                                    .alias("rent_amount")))
    pre_final_category = payment_grouped_by_category.orderBy(col("rent_amount").desc()).limit(1)

    return (category_df.select("category_id","name").join(pre_final_category,
                                                         on = "category_id", how = "inner"))

def names_of_movies_not_in_inventory(
        film_df: DataFrame,
        inventory_df: DataFrame,
)->DataFrame:
    """
    Output the names of movies that are not in the inventory.

    :param film_df:film table
    :param inventory_df:inventory table
    :return:df with "film_id", "title" ordered by film_id
    """
    missing_film_ids_df = film_df.select('film_id').subtract(inventory_df.select("film_id"))

    return (missing_film_ids_df.join(broadcast(film_df.select("film_id","title")),
                          on = 'film_id',how = "inner")
            .select("film_id","title").orderBy("film_id"))
