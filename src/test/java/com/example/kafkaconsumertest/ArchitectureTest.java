package com.example.kafkaconsumertest;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ArchitectureTest {

    private static JavaClasses classes;

    @BeforeAll
    static void importClasses() {
        classes = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("com.example.kafkaconsumertest");
    }

    @Test
    void processingShouldNotDependOnKafka() {
        rule(noClasses()
                .that().resideInAPackage("..processing..")
                .should().dependOnClassesThat().resideInAPackage("..kafka.."))
                .check(classes);
    }

    @Test
    void offsetShouldNotDependOnStatistics() {
        rule(noClasses()
                .that().resideInAPackage("..offset..")
                .should().dependOnClassesThat().resideInAPackage("..statistics.."))
                .check(classes);
    }

    @Test
    void utilShouldNotDependOnSpringWeb() {
        rule(noClasses()
                .that().resideInAPackage("..util..")
                .should().dependOnClassesThat().resideInAnyPackage("..springframework.web.."))
                .check(classes);
    }

    @Test
    void kafkaShouldNotUseStatisticsWriters() {
        rule(noClasses()
                .that().resideInAPackage("..kafka..")
                .should().dependOnClassesThat().haveSimpleNameEndingWith("CsvWriter"))
                .check(classes);
    }

    @Test
    void executionShouldNotUseSummaryWritersDirectly() {
        rule(noClasses()
                .that().resideInAPackage("..execution..")
                .should().dependOnClassesThat()
                .haveSimpleNameEndingWith("SummaryWriter"))
                .check(classes);
    }

    @Test
    void executionShouldNotUseStatisticsCsvWritersDirectly() {
        rule(noClasses()
                .that().resideInAPackage("..execution..")
                .should().dependOnClassesThat().haveSimpleNameEndingWith("CsvWriter"))
                .check(classes);
    }

    @Test
    void applicationCodeShouldNotUseFieldInjection() {
        rule(noFields()
                .that().areDeclaredInClassesThat().resideInAnyPackage("com.example.kafkaconsumertest..")
                .should().beAnnotatedWith(Autowired.class))
                .check(classes);
    }

    private static ArchRule rule(final ArchRule archRule) {
        return archRule.because("layering and dependency conventions must be preserved");
    }
}
