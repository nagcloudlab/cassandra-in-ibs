package com.hotel.booking.consistency;

import com.datastax.driver.core.*;
import com.datastax.driver.core.policies.DCAwareRoundRobinPolicy;
import com.datastax.driver.core.policies.DefaultRetryPolicy;
import com.datastax.driver.core.policies.TokenAwarePolicy;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Cassandra Writer Client for Consistency Testing
 * Continuously writes data to test cross-DC replication
 */
public class CassandraWriterClient {

    private Cluster cluster;
    private Session session;
    private PreparedStatement insertHotelStmt;
    private PreparedStatement insertBookingStmt;
    private PreparedStatement updateHotelRatingStmt;

    // Test data
    private final String[] cities = { "New York", "Paris", "London", "Tokyo", "Sydney", "Dubai" };
    private final String[] countries = { "USA", "France", "UK", "Japan", "Australia", "UAE" };
    private final String[] hotelNames = { "Grand Plaza", "Luxury Resort", "Business Inn", "Boutique Hotel",
            "City Center" };
    private final String[] roomTypes = { "standard", "deluxe", "suite", "junior_suite", "presidential" };
    private final String[] statuses = { "PENDING", "CONFIRMED", "COMPLETED", "CANCELLED" };

    private int writeCount = 0;
    private long startTime;

    public static void main(String[] args) {
        CassandraWriterClient writer = new CassandraWriterClient();

        try {
            writer.connect();
            writer.prepareStatements();
            writer.run();
        } catch (Exception e) {
            System.err.println("Error in writer: " + e.getMessage());
            e.printStackTrace();
        } finally {
            writer.close();
        }
    }

    private void connect() {
        System.out.println("=== Cassandra Writer Client ===");
        System.out.println("Connecting to Cassandra cluster...");

        // Loadbalanacer
        cluster = Cluster.builder()
                .addContactPoints("127.0.0.1", "127.0.0.2", "127.0.0.3", "127.0.0.4")
                .withPort(9042)
                .withRetryPolicy(DefaultRetryPolicy.INSTANCE)
                .withLoadBalancingPolicy(
                        new TokenAwarePolicy(
                                DCAwareRoundRobinPolicy.builder()
                                        .withLocalDc("DC1")
                                        .build()))
                .build();

        session = cluster.connect("hotel_booking");
        System.out.println("Connected to cluster: " + cluster.getClusterName());
        System.out.println("Local DC: DC1");
    }

    private void prepareStatements() {
        System.out.println("Preparing statements...");

        // Hotel insert statement
        insertHotelStmt = session.prepare(
                "INSERT INTO hotels_by_id " +
                        "(hotel_id, name, city, country, star_rating, review_rating, review_count, " +
                        "amenities, phone, created_at, updated_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()), toTimestamp(now()))");

        // Booking insert statement
        insertBookingStmt = session.prepare(
                "INSERT INTO bookings_by_customer " +
                        "(customer_id, booking_date, booking_id, check_in_date, check_out_date, " +
                        "nights, adults, room_type, status, total_amount, currency, " +
                        "hotel_id, hotel_name, hotel_city, hotel_country, hotel_rating, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))");

        // Hotel rating update statement
        updateHotelRatingStmt = session.prepare(
                "UPDATE hotels_by_id SET review_rating = ?, review_count = ?, updated_at = toTimestamp(now()) " +
                        "WHERE hotel_id = ?");

        System.out.println("Statements prepared successfully.");
    }

    private void run() {
        System.out.println("\n=== Starting Consistency Test ===");
        System.out.println("Writing data continuously...");
        System.out.println("Press Ctrl+C to stop");
        System.out.println("Monitor reads in parallel terminal\n");

        startTime = System.currentTimeMillis();

        while (true) {
            try {
                // Write hotels and bookings in batches
                writeHotelBatch();
                writeBookingBatch();
                updateRandomHotelRating();

                writeCount++;

                // Status update every 10 writes
                // if (writeCount % 10 == 0) {
                // printStatus();
                // }

                // Sleep between batches
                // Thread.sleep(2000); // 2 second pause

            } catch (Exception e) {
                System.err.println("Write error: " + e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    break;
                }
            }
        }
    }

    private void writeHotelBatch() {
        // Write 3 hotels per batch
        for (int i = 0; i < 3; i++) {
            UUID hotelId = UUID.randomUUID();
            String city = cities[ThreadLocalRandom.current().nextInt(cities.length)];
            String country = countries[ThreadLocalRandom.current().nextInt(countries.length)];
            String name = hotelNames[ThreadLocalRandom.current().nextInt(hotelNames.length)] + " " + city;
            int starRating = ThreadLocalRandom.current().nextInt(1, 6); // 1-5 stars
            BigDecimal reviewRating = BigDecimal.valueOf(ThreadLocalRandom.current().nextDouble(3.0, 5.0));
            int reviewCount = ThreadLocalRandom.current().nextInt(50, 5000);

            Set<String> amenities = generateRandomAmenities();
            String phone = generatePhoneNumber(country);

            BoundStatement bound = insertHotelStmt.bind(
                    hotelId, name, city, country, starRating,
                    reviewRating, reviewCount, amenities, phone);

            // Use QUORUM for consistency testing
            bound.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
            session.execute(bound);

            System.out.printf("[WRITE-HOTEL] %s | %s, %s | Rating: %.1f (%d reviews)\n",
                    hotelId.toString().substring(0, 8), name, city,
                    reviewRating.doubleValue(), reviewCount);
        }
    }

    private void writeBookingBatch() {
        // Write 5 bookings per batch
        for (int i = 0; i < 5; i++) {
            UUID customerId = UUID.randomUUID();
            UUID bookingId = UUID.randomUUID();
            UUID hotelId = UUID.randomUUID(); // Random hotel for testing

            // Use LocalDate for date columns, Date for timestamp columns
            com.datastax.driver.core.LocalDate bookingDate = com.datastax.driver.core.LocalDate
                    .fromDaysSinceEpoch((int) (System.currentTimeMillis() / (24 * 60 * 60 * 1000)));
            com.datastax.driver.core.LocalDate checkIn = com.datastax.driver.core.LocalDate.fromDaysSinceEpoch(
                    (int) ((System.currentTimeMillis() + (long) (Math.random() * 30 * 24 * 60 * 60 * 1000))
                            / (24 * 60 * 60 * 1000)));
            com.datastax.driver.core.LocalDate checkOut = com.datastax.driver.core.LocalDate
                    .fromDaysSinceEpoch(checkIn.getDaysSinceEpoch() + (int) (Math.random() * 7) + 1);

            int nights = checkOut.getDaysSinceEpoch() - checkIn.getDaysSinceEpoch();
            int adults = ThreadLocalRandom.current().nextInt(1, 5);
            String roomType = roomTypes[ThreadLocalRandom.current().nextInt(roomTypes.length)];
            String status = statuses[ThreadLocalRandom.current().nextInt(statuses.length)];
            BigDecimal totalAmount = BigDecimal.valueOf(ThreadLocalRandom.current().nextDouble(100.0, 2000.0));

            String city = cities[ThreadLocalRandom.current().nextInt(cities.length)];
            String country = countries[ThreadLocalRandom.current().nextInt(countries.length)];
            String hotelName = hotelNames[ThreadLocalRandom.current().nextInt(hotelNames.length)] + " " + city;
            BigDecimal hotelRating = BigDecimal.valueOf(ThreadLocalRandom.current().nextDouble(3.0, 5.0));

            BoundStatement bound = insertBookingStmt.bind(
                    customerId, bookingDate, bookingId, checkIn, checkOut,
                    nights, adults, roomType, status, totalAmount, "USD",
                    hotelId, hotelName, city, country, hotelRating);

            // Use QUORUM for consistency testing
            bound.setConsistencyLevel(ConsistencyLevel.QUORUM);
            session.execute(bound);

            System.out.printf("[WRITE-BOOKING] %s | Customer: %s | Hotel: %s | Status: %s | $%.2f\n",
                    bookingId.toString().substring(0, 8),
                    customerId.toString().substring(0, 8),
                    hotelName, status, totalAmount.doubleValue());
        }
    }

    private void updateRandomHotelRating() {
        // Update a random hotel rating to test consistency
        UUID randomHotelId = UUID.randomUUID();
        BigDecimal newRating = BigDecimal.valueOf(ThreadLocalRandom.current().nextDouble(3.0, 5.0));
        int newCount = ThreadLocalRandom.current().nextInt(100, 10000);

        BoundStatement bound = updateHotelRatingStmt.bind(newRating, newCount, randomHotelId);
        bound.setConsistencyLevel(ConsistencyLevel.QUORUM);

        try {
            session.execute(bound);
            System.out.printf("[UPDATE-RATING] %s | New Rating: %.1f (%d reviews)\n",
                    randomHotelId.toString().substring(0, 8),
                    newRating.doubleValue(), newCount);
        } catch (Exception e) {
            // Expected - hotel might not exist, that's OK for testing
            System.out.printf("[UPDATE-RATING] %s | Hotel not found (expected)\n",
                    randomHotelId.toString().substring(0, 8));
        }
    }

    private Set<String> generateRandomAmenities() {
        String[] allAmenities = { "wifi", "pool", "spa", "gym", "restaurant", "bar",
                "parking", "breakfast", "room_service", "concierge",
                "business_center", "pet_friendly", "airport_shuttle" };

        Set<String> amenities = new HashSet<>();
        int count = ThreadLocalRandom.current().nextInt(2, 7); // 2-6 amenities

        for (int i = 0; i < count; i++) {
            amenities.add(allAmenities[ThreadLocalRandom.current().nextInt(allAmenities.length)]);
        }

        return amenities;
    }

    private String generatePhoneNumber(String country) {
        switch (country) {
            case "USA":
                return "+1-" + (200 + ThreadLocalRandom.current().nextInt(800)) + "-555-" +
                        String.format("%04d", ThreadLocalRandom.current().nextInt(10000));
            case "UK":
                return "+44-20-555-" + String.format("%04d", ThreadLocalRandom.current().nextInt(10000));
            case "France":
                return "+33-1-42-" + String.format("%02d", ThreadLocalRandom.current().nextInt(100)) +
                        "-" + String.format("%02d", ThreadLocalRandom.current().nextInt(100));
            default:
                return "+1-555-" + String.format("%04d", ThreadLocalRandom.current().nextInt(10000));
        }
    }

    // private void printStatus() {
    // long elapsed = System.currentTimeMillis() - startTime;
    // double rate = writeCount / (elapsed / 1000.0);
    // System.out.printf("\n--- STATUS UPDATE ---\n");System.out.printf("Writes
    // completed: %d\n",writeCount);System.out.printf("Time elapsed: %.1f
    // seconds\n",elapsed/1000.0);System.out.printf("Write rate: %.1f
    // operations/second\n",rate);System.out.printf("Using consistency level:
    // QUORUM\n");System.out.printf("----------------------\n\n");
    // }

    private void close() {
        if (session != null && !session.isClosed()) {
            session.close();
        }
        if (cluster != null && !cluster.isClosed()) {
            cluster.close();
        }
        System.out.println("\nWriter client disconnected.");
    }
}