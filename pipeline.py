import logging

from analytics.actors import (
    top_3_children_actors,
    top_10_richest_actors,
)
from analytics.cities import active_inactive_in_cities, rent_most_cities_special_names
from analytics.films import (
    highest_payed_category,
    names_of_movies_not_in_inventory,
    number_of_movies_in_each_category,
)
from ports.reader import ReaderPort
from ports.writer import WriterPort

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

def run_analytics (reader : ReaderPort,
                   writer : WriterPort
                   )->None:
    """
    Load Pagila tables via "reader", run analytics transforms and write reports


    :param reader:reader adapter
    :param writer:writer adapter
    :return:None
    """
    film_df = reader("film")
    category_df = reader("category")
    payment_df = reader("payment")
    rental_df = reader("rental")
    inventory_df = reader("inventory")
    film_category_df = reader("film_category")
    film_actor_df = reader("film_actor")
    actor_df = reader("actor")
    customer_df = reader("customer")
    address_df = reader("address")
    city_df = reader("city")

    cached_dfs = (rental_df, payment_df, inventory_df, film_category_df, category_df)
    for df in cached_dfs:
        df.cache()
    try:
        logger.info("Calculating movie count per category (descending).")
        writer.write_into_console(number_of_movies_in_each_category(
            film_category_df=film_category_df,
            category_df=category_df,
        ))
        logger.info("Calculating highest-grossing movie category.")
        writer.write_into_console(highest_payed_category(
            payment_df=payment_df,
            rental_df=rental_df,
            inventory_df=inventory_df,
            film_category_df=film_category_df,
            category_df=category_df,
        ))
        logger.info("Finding movies not present in inventory.")
        writer.write_into_console(names_of_movies_not_in_inventory(
            film_df=film_df,
            inventory_df=inventory_df,
        ))
        logger.info("Calculating top 10 actors by total rental revenue.")
        writer.write_into_console(top_10_richest_actors(
            payment_df=payment_df,
            rental_df=rental_df,
            inventory_df=inventory_df,
            film_actor_df=film_actor_df,
            actor_names_df =actor_df,
        ))
        logger.info("Calculating top 3 actors in 'Children' category (including ties).")
        writer.write_into_console(top_3_children_actors(
            film_category_df=film_category_df,
            category_df=category_df,
            film_actor_df=film_actor_df,
            actor_df=actor_df,
        ))
        logger.info("Calculating active and inactive customers per city.")
        writer.write_into_console(active_inactive_in_cities(
            customer_df=customer_df,
            address_df=address_df,
            city_df=city_df
        ))
        logger.info("Calculating top rental-hour categories for "
                     "cities starting with 'a' and containing '-'.")
        writer.write_into_console(rent_most_cities_special_names(
            city_df=city_df,
            rental_df=rental_df,
            customer_df=customer_df,
            address_df=address_df,
            inventory_df=inventory_df,
            film_category_df=film_category_df,
            category_df=category_df,
        ))
    finally:
        for df in cached_dfs:
            df.unpersist()

