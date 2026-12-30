package dev.simcompare.service;

enum Stage {
    READ("io"), PLAN("compute"), ALIGN("compute"), MERGE("compute"),
    SNAPSHOT("io"), SCORE("compute"), REPORT("io");

    final String pool;
    Stage(String pool) { this.pool=pool; }
    boolean publishes() { return this==SNAPSHOT || this==REPORT; }
}
