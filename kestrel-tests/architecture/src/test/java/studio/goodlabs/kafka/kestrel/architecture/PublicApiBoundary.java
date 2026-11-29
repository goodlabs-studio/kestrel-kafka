// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaMember;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.JavaType;
import com.tngtech.archunit.core.domain.JavaTypeVariable;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * ADR-0008: a type a caller can reach never exposes an implementation type. The designated public API
 * packages are checked; classes in them that no caller can reach, and everything outside them, are free to use
 * implementation types. A class that is itself in an internal package is implementation, however its package
 * is selected, and is not checked; what exposes it is.
 *
 * <p>"Exposes" means appearing in what a caller can compile against: a field type, a method's return,
 * parameter or thrown types, a constructor's parameters, a supertype, the bounds of a declared type parameter
 * (of the class, a method or a constructor), and any generic argument, wildcard bound or array component of
 * those. Inherited members count: a public class that extends a class with a public
 * method returning an internal type exposes it too.
 */
final class PublicApiBoundary {

    /**
     * Packages whose types are implementation, whatever module they are in (ADR-0008): anything named
     * {@code internal}, generated wire types, and the service implementations and runner internals of the
     * application. The list is the {@code internal} entries of {@code kestrel-dist/package-classification.txt}
     * (#114), handed in by the caller; nothing here keeps a copy.
     */
    private final String[] internal;

    private PublicApiBoundary(String[] internal) {
        this.internal = internal.clone();
    }

    /** The rule for the given designated public packages, with the given packages as implementation. */
    static ArchRule rule(String[] internalPackages, String... publicApiPackages) {
        return new PublicApiBoundary(internalPackages).build(publicApiPackages);
    }

    /** The rule as the repository designates it: the public and internal entries of the classification file. */
    static ArchRule rule(PackageClassification classification) {
        return rule(
                classification.patterns(PackageClassification.Kind.INTERNAL),
                classification.patterns(PackageClassification.Kind.PUBLIC));
    }

    private ArchRule build(String[] publicApiPackages) {
        return classes()
                .that(residesIn(publicApiPackages))
                .and(DescribedPredicate.not(JavaClass.Predicates.resideInAnyPackage(internal)
                        .as("are implementation")))
                .and(accessibleToCallers())
                .should(exposeNoInternalType())
                .because("ADR-0008: public types never expose types of internal or wire packages");
    }

    private static DescribedPredicate<JavaClass> residesIn(String... packages) {
        return JavaClass.Predicates.resideInAnyPackage(packages).as("reside in the public API packages");
    }

    private static DescribedPredicate<JavaClass> accessibleToCallers() {
        return new DescribedPredicate<>("are accessible to callers") {
            @Override
            public boolean test(JavaClass type) {
                return accessible(type);
            }
        };
    }

    private static boolean accessible(JavaClass type) {
        boolean reachable = type.getModifiers().contains(JavaModifier.PUBLIC)
                || (type.getModifiers().contains(JavaModifier.PROTECTED) && type.getEnclosingClass().isPresent());
        return reachable && type.getEnclosingClass().map(PublicApiBoundary::accessible).orElse(true);
    }

    private boolean isInternal(JavaClass type) {
        return JavaClass.Predicates.resideInAnyPackage(internal).test(type);
    }

    /** What a caller can use of a member: public, or protected on a class that can be extended. */
    private static boolean usable(JavaMember member, JavaClass through) {
        if (member.getModifiers().contains(JavaModifier.SYNTHETIC)) {
            return false;
        }
        return member.getModifiers().contains(JavaModifier.PUBLIC)
                || (member.getModifiers().contains(JavaModifier.PROTECTED)
                        && !through.getModifiers().contains(JavaModifier.FINAL));
    }

    private ArchCondition<JavaClass> exposeNoInternalType() {
        return new ArchCondition<>("expose no type from an internal or wire package") {
            @Override
            public void check(JavaClass type, ConditionEvents events) {
                for (String exposure : exposures(type)) {
                    events.add(SimpleConditionEvent.violated(type, exposure));
                }
            }
        };
    }

    private List<String> exposures(JavaClass type) {
        List<String> found = new ArrayList<>();
        type.getSuperclass().ifPresent(superclass -> collect(found, type.getName() + " extends", superclass));
        for (JavaType implemented : type.getInterfaces()) {
            collect(found, type.getName() + " implements", implemented);
        }
        collectBounds(found, type.getName(), type.getTypeParameters());
        for (JavaField field : type.getAllFields()) {
            if (usable(field, type)) {
                collect(found, label(type, field) + " has the type", field.getType());
            }
        }
        for (JavaConstructor constructor : type.getConstructors()) {
            if (usable(constructor, type)) {
                collectBounds(found, label(type, constructor), constructor.getTypeParameters());
                for (JavaType parameter : constructor.getParameterTypes()) {
                    collect(found, label(type, constructor) + " takes", parameter);
                }
            }
        }
        for (JavaMethod method : type.getAllMethods()) {
            if (usable(method, type)) {
                collectBounds(found, label(type, method), method.getTypeParameters());
                collect(found, label(type, method) + " returns", method.getReturnType());
                for (JavaType parameter : method.getParameterTypes()) {
                    collect(found, label(type, method) + " takes", parameter);
                }
                for (JavaClass thrown : method.getThrowsClause().getTypes()) {
                    collect(found, label(type, method) + " throws", thrown);
                }
            }
        }
        return found;
    }

    private static String label(JavaClass through, JavaMember member) {
        String owner = member.getOwner().equals(through)
                ? through.getName()
                : through.getName() + " (inherited from " + member.getOwner().getName() + ")";
        return owner + "." + member.getName();
    }

    private void collectBounds(List<String> found, String owner, List<? extends JavaTypeVariable<?>> parameters) {
        for (JavaTypeVariable<?> parameter : parameters) {
            for (JavaType bound : parameter.getUpperBounds()) {
                collect(found, owner + " declares " + parameter.getName() + " bounded by", bound);
            }
        }
    }

    private void collect(List<String> found, String what, JavaType type) {
        Set<JavaClass> involved = new LinkedHashSet<>(type.getAllInvolvedRawTypes());
        for (JavaClass candidate : involved) {
            JavaClass base = candidate.getBaseComponentType();
            if (isInternal(base)) {
                found.add(what + " " + base.getName());
            }
        }
    }
}
