package com.example.volckafka;

import java.util.HashMap;
import java.util.Map;

public final class Main {

    public static void main(String[] args) throws Exception {
        String role = args.length > 0 ? args[0] : "api";
        Map<String, String> opt = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            String a = args[i];
            if (a.startsWith("--")) {
                int p = a.indexOf('=');
                if (p > 0) {
                    opt.put(a.substring(2, p), a.substring(p + 1));
                }
            }
        }
        switch (role) {
            case "api" -> new ApiServer(opt).start();
            case "risk" -> new RiskServer(opt).start();
            case "consumer" -> new OrderConsumer(opt).run();
            default -> {
                System.out.println("usage: java -jar volc-kafka-order-peak.jar <api|risk|consumer> [--k=v]");
                System.exit(1);
            }
        }
    }

    private Main() {
    }
}
