-- Each service owns one database. No service reads another service's tables.
create database payment;
create database settlement;
create database notification;
