package com.hotel.booking.consistency;

import com.datastax.driver.core.*;
import com.datastax.driver.core.policies.DCAwareRoundRobinPolicy;
import com.datastax.driver.core.policies.DefaultRetryPolicy;
import com.datastax.driver.core.policies.TokenAwarePolicy;

import java.math.BigDecimal;

/**
 * Simple Cassandra Reader Client
 * Reads and displays data from tables
 */
public class CassandraReaderClient {
    private Cluster cluster;
    private Session session;
    private PreparedStatement selectRecentHotelsStmt;
    private PreparedStatement selectRecentBookingsStmt;

    private int readCount = 0;
    private long startTime;

    public static void main(String[] args) {
        // Check command line arguments for DC preference
        String preferredDC = "DC1";
        if (args.length > 0 && (args[0].equals("DC1") || args[0].equals("DC2"))) {
            preferredDC = args[0];
        }

        CassandraReaderClient reader = new CassandraReaderClient();

        try {
            reader.connect(preferredDC);
            reader.prepareStatements();
            reader.runReadTest();
        } catch (Exception e) {
            System.err.println("Error in reader: " + e.getMessage());
            e.printStackTrace();
        } finally {
            reader.close();
        }
    }

    private void connect(String preferredDC) {
        System.out.println("=== Simple Cassandra Reader Client ===");
        System.out.printf("Reading from DC: %s\n", preferredDC);
        System.out.println("Connecting to Cassandra cluster...");

        // Connect to different nodes based on DC preference
        String[] contactPoints;
        if ("DC2".equals(preferredDC)) {
            contactPoints = new String[] { "127.0.0.5", "127.0.0.6", "127.0.0.7", "127.0.0.8" };
        } else {
            contactPoints = new String[] { "127.0.0.1", "127.0.0.2", "127.0.0.3", "127.0.0.4" };
        }

        cluster = Cluster.builder()
                .addContactPoints(contactPoints)
                .withPort(9042)
                .withRetryPolicy(DefaultRetryPolicy.INSTANCE)
                .withLoadBalancingPolicy(
                        new TokenAwarePolicy(
                                DCAwareRoundRobinPolicy.builder()
                                        .withLocalDc(preferredDC)
                                        .build()))
                .build();

        session = cluster.connect("hotel_booking");
        System.out.println("Connected to cluster: " + cluster.getClusterName());
        System.out.printf("Reading from DC: %s\n", preferredDC);
    }

    private void prepareStatements() {
        System.out.println("Preparing statements...");

        // Select recent data with LIMIT
        selectRecentHotelsStmt = session.prepare(
                "SELECT hotel_id, name, city, star_rating, review_rating, created_at " +
                        "FROM hotels_by_id LIMIT 10");

        selectRecentBookingsStmt = session.prepare(
                "SELECT customer_id, booking_date, booking_id, hotel_name, status, total_amount " +
                        "FROM bookings_by_customer LIMIT 15");

        System.out.println("Statements prepared successfully.");
    }

    private void runReadTest() {
        System.out.println("\n=== Reading Hotel Booking Data ===");
        System.out.println("Displaying data as it's written by the writer...");
        System.out.println("Press Ctrl+C to stop\n");

        startTime = System.currentTimeMillis();

        while (true) {
            try {
                readAndDisplayData();
                readCount++;

                // Status update every 10 reads
                if (readCount % 10 == 0) {
                    printStatus();
                }

                // Sleep between read cycles
                // Thread.sleep(5000); // 5 second pause

            } catch (Exception e) {
                System.err.println("Read error: " + e.getMessage());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ie) {
                    break;
                }
            }
        }
    }

    private void readAndDisplayData() {
        System.out.println("\n--- Current Hotel Data ---");
        readHotels();

        System.out.println("\n--- Current Booking Data ---");
        readBookings();

        System.out.println("========================================");
    }

    private void readHotels() {
        try {
            BoundStatement hotelBound = selectRecentHotelsStmt.bind();
            hotelBound.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
            ResultSet hotelResult = session.execute(hotelBound);

            int count = 0;
            for (Row row : hotelResult) {
                count++;
                String name = row.getString("name");
                String city = row.getString("city");
                int stars = row.getInt("star_rating");
                BigDecimal rating = row.getDecimal("review_rating");
                String hotelId = row.getUUID("hotel_id").toString().substring(0, 8);

                System.out.printf("  Hotel %d: %s (%s) | %s, %s | %d stars | Rating: %.1f\n",
                        count,
                        hotelId,
                        name != null ? name : "Unknown",
                        city != null ? city : "Unknown",
                        city != null ? city : "Unknown",
                        stars,
                        rating != null ? rating.doubleValue() : 0.0);
            }

            if (count == 0) {
                System.out.println("  No hotels found.");
            }

        } catch (Exception e) {
            System.err.println("  Error reading hotels: " + e.getMessage());
        }
    }

    private void readBookings() {
        try {
            BoundStatement bookingBound = selectRecentBookingsStmt.bind();
            bookingBound.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
            ResultSet bookingResult = session.execute(bookingBound);

            int count = 0;
            for (Row row : bookingResult) {
                count++;
                String hotelName = row.getString("hotel_name");
                String status = row.getString("status");
                BigDecimal amount = row.getDecimal("total_amount");
                com.datastax.driver.core.LocalDate bookingDate = row.getDate("booking_date");
                String customerId = row.getUUID("customer_id").toString().substring(0, 8);
                String bookingId = row.getUUID("booking_id").toString().substring(0, 8);

                System.out.printf(
                        "  Booking %d: %s (%s) | Customer: %s | Hotel: %s | Status: %s | Amount: $%.2f | Date: %s\n",
                        count,
                        bookingId,
                        hotelName != null ? hotelName : "Unknown Hotel",
                        customerId,
                        hotelName != null ? hotelName : "Unknown Hotel",
                        status != null ? status : "UNKNOWN",
                        amount != null ? amount.doubleValue() : 0.0,
                        bookingDate != null ? bookingDate.toString() : "Unknown Date");

                if (count >= 8)
                    break; // Show only first 8 bookings for readability
            }

            if (count == 0) {
                System.out.println("  No bookings found.");
            }

        } catch (Exception e) {
            System.err.println("  Error reading bookings: " + e.getMessage());
        }
    }

    private void printStatus() {
        long elapsed = System.currentTimeMillis() - startTime;
        double rate = readCount / (elapsed / 1000.0);

        System.out.printf("\n=== READ STATUS ===\n");
        System.out.printf("Read cycles: %d\n", readCount);
        System.out.printf("Time elapsed: %.1f seconds\n", elapsed / 1000.0);
        System.out.printf("Read rate: %.1f cycles/second\n", rate);
        System.out.printf("Using consistency: LOCAL_QUORUM\n");
        System.out.printf("===================\n");
    }

    private void close() {
        if (session != null && !session.isClosed()) {
            session.close();
        }
        if (cluster != null && !cluster.isClosed()) {
            cluster.close();
        }
        System.out.println("\nReader client disconnected.");
    }
}