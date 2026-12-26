package io.railyard.contracts;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The samples were written by hand, so they check the contracts and not the simulator. */
class SamplesTest {

    private static final Path SAMPLES = Path.of("../../contracts/samples");
    private static final List<String> CONTRACTS = List.of(
            "taf.wagon-movement-1.0",
            "csv.partner-b-movements",
            "csv.delay-reports",
            "train-running.v1",
            "train-running.v2",
            "reference.manifest",
            "weather.open-meteo-hourly",
            "cif.timetable-1.0");

    static Stream<Path> valid() throws IOException {
        return Files.list(SAMPLES.resolve("valid"));
    }

    static Stream<Path> invalid() throws IOException {
        return Files.list(SAMPLES.resolve("invalid"));
    }

    private static List<String> violations(Path sample) throws IOException {
        String file = sample.getFileName().toString();
        String contract =
                CONTRACTS.stream().filter(file::startsWith).findFirst().orElseThrow();
        return Contract.named(contract).violations(Files.readAllBytes(sample));
    }

    @ParameterizedTest
    @MethodSource
    void valid(Path sample) throws IOException {
        assertThat(violations(sample)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource
    void invalid(Path sample) throws IOException {
        assertThat(violations(sample)).isNotEmpty();
    }

    @Test
    void everyContractHasBothKindsOfSamples() throws IOException {
        for (String directory : List.of("valid", "invalid")) {
            try (Stream<Path> files = Files.list(SAMPLES.resolve(directory))) {
                List<String> names = files.map(f -> f.getFileName().toString()).toList();
                assertThat(CONTRACTS).allSatisfy(c -> assertThat(names).anyMatch(name -> name.startsWith(c)));
            }
        }
    }
}
