-- Source baseline. Dates are UTC and city is the clinic city.
USE CareBridge_Analytics_DB;
SELECT DATE(a.appointment_datetime) AS appointment_date, c.clinic_id, c.clinic_name,
       c.city, a.booking_channel, COUNT(*) AS appointment_count
FROM baseline_appointments a
JOIN baseline_clinics c ON c.clinic_id = a.clinic_id
GROUP BY DATE(a.appointment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel
ORDER BY appointment_date, c.clinic_id, a.booking_channel;
