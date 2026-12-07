from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast, col


def active_inactive_in_cities(
        customer_df: DataFrame,
        address_df: DataFrame,
        city_df: DataFrame,
        )->DataFrame:
    """
    Outputs cities with the number of active and inactive customers (active - customer.active = 1).
    Sorts by the number of inactive customers in descending order.

    :param customer_df: customer table
    :param address_df: address table
    :param city_df:city table
    :return:df with "city_id", "city", "active_users", "inactive_users"
    """

    city_customer_df = (customer_df.select("address_id","active")
                        .join(broadcast(address_df.select("address_id","city_id")),
                              on = 'address_id',how = 'inner')
                        .join(broadcast(city_df.select("city_id","city")),
                              on = 'city_id', how = 'inner')
                        )

    return (city_customer_df.groupBy("city_id", "city").agg(
        F.sum(F.when(F.col("active") == 1, 1).otherwise(0)).alias("active_users"),
        F.sum(F.when(F.col("active") == 0, 1).otherwise(0)).alias("inactive_users")
    ).orderBy(col("inactive_users").desc()))


def most_expensive_agg(
        df: DataFrame,
)->DataFrame:
    """
    Outputs the category of movies on which the most money was spent.

    :param df:df containing name and rental hours columns
    :return:single-row df with name and rounded rental_hours_per_category( max )
    """
    return  (df.groupby("name").agg(
        F.round((F.sum("rental_hours")),2).alias("rental_hours_per_category")
    ).orderBy(col("rental_hours_per_category").desc()
              ).limit(1))


def rent_most_cities_special_names(
        city_df: DataFrame,
        rental_df: DataFrame,
        customer_df: DataFrame,
        address_df: DataFrame,
        inventory_df: DataFrame,
        film_category_df: DataFrame,
        category_df: DataFrame,
)->DataFrame:
    """
    Outputs the category of movies that have the highest number of total rental hours
    in the cities (customer.address_id in this city), and that start with the letter “a”.
    Does the same for cities with a “-” symbol.

    :param city_df:city table
    :param rental_df:rental table
    :param customer_df:customer table
    :param address_df:address table
    :param inventory_df:inventory table
    :param film_category_df:film-category table
    :param category_df:category table
    :return:df with "city_group","name" and rental_hours_per_category( max )
    """
    cat_with_name = (rental_df.select('customer_id','rental_date','return_date','inventory_id'
                                    ).filter(F.col('return_date').isNotNull())
                       .join(inventory_df.select("inventory_id","film_id"),
                             on = 'inventory_id',how='inner')
                       .join(film_category_df.select("film_id","category_id"),
                             on = 'film_id', how ='inner')
                       .join(broadcast(category_df.select("category_id","name")),
                             on ='category_id',how='inner')
                       )
    city_with_customer = (address_df.select('address_id','city_id')
                      .join(customer_df.select('customer_id','address_id'),
                              on = 'address_id',how='inner')
                      .join(broadcast(city_df.select("city_id","city")),
                            on = 'city_id', how ='inner')
                      )

    city_category_customer = cat_with_name.join(city_with_customer,on ='customer_id',how='inner')

    rental_hours = city_category_customer.withColumn("rental_hours",
                                              (F.timestamp_diff("second",
                                                                'rental_date',
                                                                'return_date') / 3600))

    a_filtered_city_names = rental_hours.filter(F.col("city").ilike('a%'))
    hyphen_filtered_city_name = rental_hours.filter(F.col("city").like('%-%'))

    result_categories_a = (most_expensive_agg(a_filtered_city_names)
                           .withColumn("city_group", F.lit("starts_with_a")))

    result_categories_hyphen = (most_expensive_agg(hyphen_filtered_city_name)
                                .withColumn("city_group", F.lit("contains_hyphen")))

    result = result_categories_a.unionByName(result_categories_hyphen)
    return result.select("city_group", "name", "rental_hours_per_category")

