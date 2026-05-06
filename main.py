from pyspark.sql import SparkSession
from pyspark.sql.functions import count, desc, row_number, col
from pyspark.sql.window import Window

if __name__ == "__main__":
    spark = SparkSession.builder.appName("Analyse SNCF des objets trouvés").getOrCreate()

    # Charger le fichier CSV en DataFrame
    df = (
        spark.read
        .option("header", "true")
        .option("sep", ";")
        .csv("Resource/objets-trouves-restitution.csv")
    )

    # Question 1: Top 5 gares qui trouvent le plus d’objets
    top5_gares = (
        df.groupBy("gare")
        .agg(count("*").alias("nombre_objets"))
        .orderBy(desc("nombre_objets"))
        .limit(5)
    )

    print("Top 5 gares qui trouvent le plus d’objets :")
    top5_gares.show()

    # Question 2: Pour chaque gare, la nature de l'objet le plus trouvé
    objets_par_gare_et_nature = (
        df
        .filter(col("Gare").isNotNull())
        .groupBy("Gare", "Nature d'objets")
        .agg(count("*").alias("nombre_objets"))
    )

    fenetre_gare = Window.partitionBy("Gare").orderBy(desc("nombre_objets"))

    nature_objet_top_par_gare = (
        objets_par_gare_et_nature
        .withColumn("rang", row_number().over(fenetre_gare))
        .filter("rang = 1")
        .drop("rang")
        .orderBy("Gare")
    )

    nombre_lignes_a_afficher = nature_objet_top_par_gare.count()

    print("Nature de l’objet le plus trouvé pour chaque gare :")
    nature_objet_top_par_gare.show(nombre_lignes_a_afficher, truncate=False)

    spark.stop()