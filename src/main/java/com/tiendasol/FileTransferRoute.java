package com.tiendasol;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.main.Main;

public class FileTransferRoute extends RouteBuilder {

    public static void main(String[] args) throws Exception {
        Main main = new Main();
        main.configure().addRoutesBuilder(new FileTransferRoute());
        main.run();
    }

    @Override
    public void configure() throws Exception {

        onException(Exception.class)
                .handled(true)
                .log("Error procesando ${file:name}: ${exception.message}")
                .to("file:./error");

        from("file:./input?delete=true")
                .routeId("file-processing-route")

                .log("Archivo detectado: ${file:name}")

                // Validación
                .process(exchange -> {
                    String body = exchange.getIn().getBody(String.class);

                    if (!body.contains("patient_id,full_name,appointment_date,insurance_code")) {
                        throw new Exception("Cabecera inválida");
                    }

                    String[] lines = body.split("\n");

                    for (int i = 1; i < lines.length; i++) {
                        String[] fields = lines[i].split(",");

                        if (fields.length < 4)
                            throw new Exception("Campos incompletos");

                        if (fields[1].isEmpty())
                            throw new Exception("Nombre vacío");

                        if (!fields[2].matches("\\d{4}-\\d{2}-\\d{2}"))
                            throw new Exception("Fecha inválida");

                        if (!fields[3].matches("IESS|PRIVADO|NINGUNO"))
                            throw new Exception("Seguro inválido");
                    }
                })

                // Flujo válido
                .log("Archivo válido: ${file:name}")

                .to("file:./output")

                .toD("file:./archive?fileName=${file:name.noext}_${date:now:yyyy-MM-dd_HHmmss}.csv")

                .log("Archivo procesado correctamente: ${file:name}");
    }
}