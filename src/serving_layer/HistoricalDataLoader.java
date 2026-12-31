import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.TimeZone;

public class HistoricalDataLoader {

    private static final String URL =
        "jdbc:phoenix:thin:url=http://phoenix-queryserver:8765;serialization=PROTOBUF";

    private static final int BATCH_SIZE = 500;

    private static final String PRICE_SQL =
        "UPSERT INTO ENERGINET_PRICES (" +
        "PRICEAREA, TIMEUTC, DAYAHEADPRICEEUR, DAYAHEADPRICEDKK" +
        ") VALUES (?, ?, ?, ?)";

    private static final String PRODUCTION_SQL =
        "UPSERT INTO ENERGINET_PRODUCTION (" +
        "PRICEAREA, HOURUTC, CENTRALPOWERMWH, LOCALPOWERMWH, " +
        "COMMERCIALPOWERMWH, LOCALPOWERSELFCONMWH, " +
        "OFFSHOREWINDLT100MW_MWH, OFFSHOREWINDGE100MW_MWH, " +
        "ONSHOREWINDLT50KW_MWH, ONSHOREWINDGE50KW_MWH, " +
        "HYDROPOWERMWH, SOLARPOWLT10KW_MWH, " +
        "SOLARPOWGE10LT40KW_MWH, SOLARPOWGE40KW_MWH, " +
        "SOLARPOWERSELFCONMWH, GROSSCONSUMPTIONMWH, POWERTOHEATMWH" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String ENERGY_WEATHER_SQL =
        "UPSERT INTO ENERGY_WEATHER (" +
        "PRICEAREA, HOURUTC, AVGPRICEDKK, AVGPRICEEUR, " +
        "GROSSCONSUMPTIONMWH, WINDPRODUCTIONMWH, SOLARPRODUCTIONMWH, " +
        "TEMPERATUREC, WINDSPEEDMS" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static void load(
        Connection connection,        String file,
        String sql,
        int expectedColumns,
        int limit
    ) throws Exception {

        int count = 0;
        int pending = 0;

        try (
            BufferedReader reader = Files.newBufferedReader(Path.of(file));
            PreparedStatement statement = connection.prepareStatement(sql)
        ) {
            String line;

            while ((limit == 0 || count < limit)
                    && (line = reader.readLine()) != null) {

                String[] fields = line.split(",", -1);

                if (fields.length != expectedColumns) {
                    throw new IllegalArgumentException(
                        "Invalid column count at row " + (count + 1)
                    );
                }

                statement.setString(1, fields[0]);

                Timestamp timestamp = Timestamp.from(
                    LocalDateTime.parse(fields[1])
                        .toInstant(ZoneOffset.UTC)
                );

                statement.setTimestamp(2, timestamp);

                for (int i = 2; i < fields.length; i++) {
                    if (fields[i].isEmpty()) {
                        statement.setNull(i + 1, Types.DOUBLE);
                    } else {
                        statement.setDouble(
                            i + 1,
                            Double.parseDouble(fields[i])
                        );
                    }
                }

                statement.addBatch();
                count++;
                pending++;

                if (pending == BATCH_SIZE) {
                    statement.executeBatch();
                    connection.commit();
                    statement.clearBatch();
                    pending = 0;

                    System.out.println(
                        file + ": " + count + " records committed"
                    );
                }
            }

            if (pending > 0) {
                statement.executeBatch();
                connection.commit();
            }

            System.out.println(
                "Completed: " + file + " - " + count + " records"
            );

        } catch (Exception e) {
            connection.rollback();
            throw e;
        }
    }

    public static void main(String[] args) throws Exception {

        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));

        if (args.length != 3 && args.length != 4) {
            throw new IllegalArgumentException(
                "Usage: HistoricalDataLoader <prices.csv> " +
                "<production.csv> [energy_weather.csv] <limit>"
            );
        }

        int limit = Integer.parseInt(args[args.length - 1]);

        if (limit < 0) {
            throw new IllegalArgumentException(                "Limit must be zero or positive"
            );
        }

        Class.forName(
            "org.apache.phoenix.queryserver.client.Driver"
        );

        try (Connection connection = DriverManager.getConnection(URL)) {

            connection.setAutoCommit(false);

            System.out.println("Connected to Phoenix Query Server");

            load(connection, args[0], PRICE_SQL, 4, limit);
            load(connection, args[1], PRODUCTION_SQL, 17, limit);
            if (args.length == 4) {
                load(connection, args[2], ENERGY_WEATHER_SQL, 9, limit);
            }

            System.out.println("Historical data loading completed.");
        }    }
}