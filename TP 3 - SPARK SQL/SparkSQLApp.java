package ma.enset;

import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.col;
public class SparkSQLApp {
    public static void main(String[] args) throws AnalysisException {
        SparkSession ss=SparkSession
                .builder()
                .appName("SparkSQLApp")
                .master("local[*]").getOrCreate();

        Dataset<Row> df1= ss.read().option("header",true).option("inferSchema",true).csv("commandes.csv");
        Dataset<Row> df_na=df1.na().drop();
        df_na.createTempView("commandes");
        df_na.printSchema();
        df_na.show();
       // df1.select(col("client"),col("ville").as("Ville de vente")).show();
        //filtrer Where
     //df1.where(col("id_commande").leq(10)).show();
       // df1.where("id_commande <= 10").show();
        //le nombre de commandes par ville
       //df1.groupBy("ville").count().show();

     ss.sql("select ville,count('id_commande') from commandes group by ville ").show();
    }
}
