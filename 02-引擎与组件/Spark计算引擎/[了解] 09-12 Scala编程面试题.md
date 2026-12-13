# [了解] 09-12 Scala编程面试题

## 📌 一句话总览

> 本文档把 Scala 编程相关的 18 道面试题收拢成"语言基础与类型系统 / 函数式特性 / 面向对象与高级语法 / 手写代码"四组，覆盖 var、val、def、Any 类型层级、Nil / Null / None / Nothing、方法与函数、柯里化与闭包、单例对象与伴生对象、case class、trait、隐式转换、模式匹配、泛型变型，以及三道手写题。
>
> 面试里的问法要么是拿 Scala 和 Java 的相应概念做比较，要么是问 Scala 特有的语法概念（闭包、柯里化、隐式转换、模式匹配）；一般企业以 SparkSQL 为主，Scala 问得比较少甚至不问，社招实际面试占比 5% 不到，只有汇丰、花旗、亚马逊等外企问过，校招有时会看基础问一些。因此本篇定位为低频了解档，社招同学不必刻意准备、可适当忽略。
>
> 考察频率 ★☆☆☆☆ ｜ 必背点数 0/18 ｜ 建议时长 28min

---

## 🗺️ 知识地图

```text
Scala 编程面试题
├── 一、语言基础与类型系统
│   ├── Scala 与 Java 的本质区别与联系（了解）
│   ├── var / val / def 三个关键字（了解）
│   ├── 数据类型与 Any 类型层级（了解）
│   ├── Nil / Null / None / Nothing 四类区别（了解）
│   └── 泛型的协变 / 逆变 / 非变（了解）
├── 二、函数式特性
│   ├── 柯里化与部分应用（熟悉）← 高频追问
│   ├── 闭包与自由变量捕获（熟悉）← 高频追问
│   ├── 方法与函数的区别（了解）
│   ├── 高阶函数与 Function 类型（了解）
│   └── 模式匹配与提取器（了解）
├── 三、面向对象与高级语法
│   ├── case class 与 case object（熟悉）← 高频追问
│   ├── trait 与 abstract class 的区别（熟悉）
│   ├── 隐式转换与二次编译（熟悉）← 高频追问
│   ├── 单例对象 object 与伴生对象（了解）
│   └── case class 与 class 的区别（了解）
└── 四、手写代码
    ├── 统计文本 top3 单词（了解）
    ├── 手写二分查找（了解）
    └── 尾递归阶乘与 @tailrec（了解）
```

---

## 📖 核心内容

### 🟡 熟悉 1：scala 中的柯里化指的是什么？使用场景是什么？（原文第 7 节）

**【一句话答案】**
柯里化（Currying）是把接受多个参数的函数转换为一系列接受单个参数的函数的技术：每次只接受一个参数并返回一个新函数来接受下一个参数，直到所有参数处理完毕才返回最终结果；它常用于部分应用参数、延迟计算与函数组合。

**【展开讲解】**

```scala
def add(x: Int)(y: Int): Int = x + y
```

这个函数 add 接受两个参数 x 和 y，但被分成了两个参数组：(x: Int) 和 (y: Int)，可以分步调用：

```scala
val addFive = add(5) _  // 部分应用，返回一个函数
val result = addFive(10) // 调用返回的函数
println(result)  // 输出：15
```

- `add(5) _` 是部分应用，表示固定第一个参数 x 为 5，返回一个接受第二个参数 y 的函数。
- `addFive(10)` 调用返回的函数，传入 y 为 10，最终计算结果为 15。

**柯里化的优点**

1. **代码复用**：可以通过部分应用生成新的函数，减少重复代码。
2. **延迟计算**：可以分步传递参数，延迟最终计算。
3. **函数组合**：柯里化函数更容易与其他高阶函数结合使用。

**柯里化与非柯里化的对比**

- 非柯里化函数：`def add(x: Int, y: Int): Int = x + y`，调用时必须同时传入两个参数：`val result = add(5, 10)`。
- 柯里化函数：`def add(x: Int)(y: Int): Int = x + y`，可以分步调用：`val addFive = add(5) _`、`val result = addFive(10)`。

柯里化常用于需要部分应用参数的场景，例如**配置函数**（固定某些参数，生成特定行为的函数）与**函数组合**（将多个小函数组合成更复杂的逻辑）。

**【面试追问链】**
- 追问1：`add(5) _` 这种写法叫什么？（部分应用，固定第一个参数后返回一个接受剩余参数的函数）
- 追问2：柯里化相对非柯里化多出来的能力是什么？（分步传参，可先固定部分参数生成新函数，便于复用与函数组合）
- 追问3：柯里化在哪些场景最有用？（配置函数与函数组合，以及任何需要部分应用参数的地方）

---

### 🟡 熟悉 2：scala 中的闭包指的是什么？闭包是函数吗？使用场景有哪些？（原文第 8 节）

**【一句话答案】**
闭包（Closure）是一个函数（或方法）捕获并绑定了其外部作用域中的自由变量（free variables），即使在其定义的作用域之外执行，仍然可以访问这些变量；它本质上是函数，只是多了"记住创建时环境"的能力。

**【展开讲解】**

**闭包的核心特点**

1. **捕获自由变量**：自由变量是指在函数内部使用、但既不是函数参数也不是在函数内部定义的变量，闭包会捕获这些自由变量并将其与函数绑定。
2. **延长变量的生命周期**：局部变量的生命周期通常只限于其作用域内，闭包可以延长这些变量的生命周期，使其在函数执行时仍然可用。
3. **动态绑定**：闭包捕获的变量是动态绑定的，即在闭包创建时确定其值，而不是在函数定义时。

**闭包的示例**

```scala
def multiplier(factor: Int): Int => Int = {
  (x: Int) => x * factor  // 返回一个匿名函数，捕获了外部变量 factor
}

val timesTwo = multiplier(2)   // factor 被绑定为 2
val timesTen = multiplier(10)  // factor 被绑定为 10

println(timesTwo(5))  // 输出：10（5 * 2）
println(timesTen(5))  // 输出：50（5 * 10）
```

- `multiplier` 是一个高阶函数，它接受一个参数 factor，并返回一个匿名函数 `(x: Int) => x * factor`。
- 匿名函数捕获了外部变量 factor，即使 multiplier 函数执行完毕后，factor 仍然可以被匿名函数访问。
- timesTwo 和 timesTen 是两个闭包，它们分别绑定了不同的 factor 值（2 和 10）。

**闭包与普通函数的区别**

- **普通函数**：只依赖于其参数和内部定义的变量，不捕获外部作用域的变量。
- **闭包**：捕获并绑定了外部作用域的自由变量，即使在其定义的作用域之外执行，仍然可以访问这些变量。

**闭包的实际应用场景**

1. **回调函数**：用于实现回调，捕获调用时的上下文。
2. **函数工厂**：通过闭包动态生成函数，例如上面的 multiplier 示例。
3. **延迟计算**：闭包可以捕获某些变量，延迟到需要时才进行计算。
4. **状态保持**：在函数调用之间保持状态，例如实现计数器。

**【面试追问链】**
- 追问1：闭包是函数吗？（是，闭包就是一个捕获了外部作用域自由变量的函数，可以像普通函数一样返回和调用）
- 追问2：为什么说闭包延长了变量的生命周期？（multiplier 执行完之后 factor 仍可被返回的匿名函数访问，局部变量随闭包一起存活）
- 追问3：闭包捕获的变量何时确定值？（动态绑定，在闭包创建时确定，而不是在函数定义时）

---

### 🟡 熟悉 3：scala 中的 case class 和 case object 的作用是什么？（原文第 10 节）

**【一句话答案】**
case class 是样例类：构造器参数默认是 val（不可变）、一般不需要方法体，编译器自动生成 apply / unapply / toString / equals / hashCode / copy，默认可序列化并天然支持模式匹配；case object 是样例对象，用法基本类似但没有参数，因此没有 apply / unapply，当类型有参数时用 case class、没有参数时用 case object。

**【展开讲解】**

```scala
case class Person(name: String, age: Int)
```

**case class 声明时 Scala 自动实现**

1. 构造器中的每个参数都成为 val（除非显式声明为 var，不建议）；age 和 name 字段都由 final 修饰，也就是说 **case class 的参数默认是 immutable 类型的**。
2. 在伴生对象中提供的 **apply** 方法。
3. 默认提供 **unapply** 方法让模式匹配可以工作。
4. 自动生成 **toString、equals、hashCode 和 copy** 方法（除非显式给出这些方法的定义；除此之外样例类和其他类完全一样，可以添加字段和方法、扩展它们等）。
5. 默认是可以**序列化**的。
6. 自动从 scala.Product 中继承一些函数。
7. case class 构造函数的参数是 **public** 级别的，可以直接访问。

**case object 与 case class 的主要区别**

1. case object Person 相比 case class Person(age: Int, name: String) 缺少了 apply、unapply 方法，因为 case object 没有参数输入，apply 和 unapply 也自然失去。
2. case object 不再像 object 那样仅仅是一个单例对象，而是有像类（class）一样的特性。

**备注**：如果直接用不带参数的 case class Person，编译结果和 case object Person 一模一样，因此总结一句话——当 Person 有参数时用 case class，没有参数时用 case object，意义在于区分有参和无参。

**引入的作用**：样例类/对象不但引入很多默认方法（如 toString 等），同时也是为模式匹配而优化的类，因为默认提供了 unapply，可以直接使用模式匹配而无需自己实现 unapply 方法。

```scala
// case class不需要new来创建对象
case class User(name: String, age: Int)

object Third {
  def main(args: Array[String]): Unit = {
    val user: User = User("zhangsan", 11)
    val result = user match {
      case User("zhangsan", 11) => "yes"
      case _ => "no"
    }
    println(result)
  }
}
```

**【面试追问链】**
- 追问1：case class 为什么可以直接做模式匹配？（编译器在伴生对象里默认生成了 unapply 方法）
- 追问2：case class 和 case object 怎么选？（有参数用 case class，无参数用 case object，二者编译结果一致）
- 追问3：case class 的参数能不能改？（默认 val、final 修饰，想可变要显式声明为 var，不建议这样做）

---

### 🟡 熟悉 4：trait（特质）和 abstract class（抽象类）的区别？（原文第 12 节）

**【一句话答案】**
trait 支持通过 with 混入实现多重继承、用线性化解决冲突，但不支持构造函数参数；abstract class 只能单继承、支持构造函数参数、性能开销较小；需要多重继承或可复用行为选 trait，需要构造函数参数或做类层次结构的基类选 abstract class。两者都不能直接实例化。

**【展开讲解】**

| 特性 | trait | abstract class |
| --- | --- | --- |
| 多重继承 | 支持（通过 with 混入多个 trait） | 不支持（单继承） |
| 构造函数参数 | 不支持 | 支持 |
| 实例化 | 不能直接实例化 | 不能直接实例化 |
| 使用场景 | 可复用行为、模块化功能 | 共享逻辑、类层次结构中的基类 |
| 线性化 | 支持（解决多重继承冲突） | 不涉及 |
| 性能 | 可能引入额外开销 | 开销较小 |

**选择使用 trait 还是 abstract class**

- 如果需要多重继承或定义可复用的行为，优先选择 **trait**。
- 如果需要构造函数参数或定义类层次结构中的基类，优先选择 **abstract class**。

**【面试追问链】**
- 追问1：trait 为什么能多重继承而 abstract class 不能？（trait 通过 with 混入多个，abstract class 只能单继承）
- 追问2：混入多个 trait 出现方法冲突靠什么解决？（线性化）
- 追问3：什么情况下必须用 abstract class？（需要构造函数参数，或要作为类层次结构中的基类）

---

### 🟡 熟悉 5：Scala 中的隐式转换指的是什么？（原文第 13 节）

**【一句话答案】**
隐式转换就是把 A 转换成 B，但并不是 A 真的成了 B，而是 A 原有属性仍存在的同时又拥有了 B 的属性——本质是增强类型、扩展功能；它由编译器（scalac）在第一次编译失败时于当前作用域查找能通过的转换规则完成二次编译，用 implicit 修饰。

**【展开讲解】**

当编译器第一次编译失败的时候，会在当前的环境中查找能让代码编译通过的方法，用于将类型进行转换，实现二次编译。即当想调用对象功能时如果编译错误，编译器会尝试在当前作用域范围内查找能调用对应功能的转换规则，这个过程由编译器（scalac）完成，所以称之为隐式转换，或自动转换。

常见的隐式转换类型：① 隐式转换函数；② 隐式转换类；③ 隐式转换对象；④ 隐式转换参数；⑤ 隐式转换值。

**场景 1：类型转换**——编译器发现类型不匹配时自动查找合适的隐式转换。

```scala
implicit def doubleToInt(d: Double): Int = d.toInt

val x: Int = 3.5  // 编译器自动调用 doubleToInt(3.5)
println(x)  // 输出：3
```

**场景 2：增强现有类型的功能**——通过隐式类为现有类型添加新的方法。

```scala
implicit class RichString(str: String) {
  def shout: String = str.toUpperCase + "!"
}

val greeting = "hello"
println(greeting.shout)  // 输出：HELLO!
```

**场景 3：简化 API 设计**——隐式参数可避免显式传递某些参数。

```scala
def greet(name: String)(implicit greeting: String): Unit = {
  println(s"$greeting, $name!")
}

implicit val defaultGreeting: String = "Hello"
greet("Alice")  // 输出：Hello, Alice!
```

**场景 4：类型类模式（Type Class Pattern）**——为不同类型提供相同的行为。

```scala
trait Show[A] {
  def show(value: A): String
}

implicit val intShow: Show[Int] = new Show[Int] {
  def show(value: Int): String = s"Int: $value"
}

implicit val stringShow: Show[String] = new Show[String] {
  def show(value: String): String = s"String: $value"
}

def printValue[A](value: A)(implicit sh: Show[A]): Unit = {
  println(sh.show(value))
}

printValue(42)       // 输出：Int: 42
printValue("Scala")  // 输出：String: Scala
```

**隐式转换的注意事项**

- **避免滥用**：隐式转换虽然强大，但过度使用会导致代码难以理解和调试。
- **明确性**：尽量让隐式转换的作用范围明确，避免隐式转换的冲突。
- **性能开销**：隐式转换可能会引入额外的运行时开销，尤其是在频繁调用的场景中。

**【面试追问链】**
- 追问1：隐式转换在什么时候发生？（编译器第一次编译失败后，在当前作用域查找能让代码通过的方法，完成二次编译）
- 追问2：隐式转换会真的改变原对象吗？（不会，A 的原有属性仍在，只是额外获得 B 的能力，属于增强类型、扩展功能）
- 追问3：隐式转换有哪些常见类型？（隐式转换函数、隐式类、隐式对象、隐式参数、隐式值，共五种）

---

### ⚪ 了解 6：Scala 和 Java 的本质区别到底是什么呢？它们之间又有什么样的联系呢？（原文第 1 节）

**【核心结论】**
Java 与 Scala 都构建于 JVM 之上，都编译成 *.class 字节码跑在 JVM 上；Scala 设计之初参考了 Java 大量设计思想，可理解为 Scala 源于 Java、是 Java 的便捷版本，很多语法是为简化 Java 过于冗余的写法。区别不止于简洁：Scala 还有闭包、柯里化、隐式转换、模式匹配等独特语法，并大大扩充了 Java 中泛型的不足。Scala 能无缝调用 Java 类库，Java 不能直接调用 Scala 的特殊语法（case class、隐式转换）。

```text
        ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐
        │   Java   │   │   *.kt   │   │  *.scala │   │  *.groovy│
        └────┬─────┘   └────┬─────┘   └────┬─────┘   └────┬─────┘
             │              │              │              │
    ┌────────┴───────┐ ┌────┴──────┐ ┌─────┴────────┐ ┌───┴────────┐
    │  *.java       │ │ *.kt      │ │  *.scala     │ │ *.groovy   │
    │  java编译器    │ │ kotlin编译 │ │  scala编译器  │ │ groovy编译器 │
    └────────┬───────┘ └────┬──────┘ └─────┬────────┘ └───┬────────┘
             │              │              │              │
             └──────────────┴──────────────┼──────────────┘
             编译输出是谁都能 JVM 可执行的
                 *.class 字节码文件
                          │
                          ▼
       ┌───────────────────────────────────────┐
       │                  JVM                  │
       └───────┬─────────────┬─────────────┬───┘
               │             │             │
        java指令集      java指令集      java指令集
               │             │             │
         ┌─────▼────┐  ┌─────▼────┐  ┌─────▼─────┐
         │  apple   │  │  penguin │  │  windows  │
         │ (x86_64) │  │ (x86_64) │  │ (x86_64)  │
         └──────────┘  └──────────┘  └───────────┘
```

---

### ⚪ 了解 7：var，val 和 def 三个关键字之间的区别？（原文第 2 节）

**【核心结论】**
var 是变量声明关键字，类似 Java 中的变量，变量值可以更改但变量类型不能更改；val 是常量声明关键字，类似 Java 中在变量前加 final；def 用于声明方法（注意方法和函数的区别）。此外还有 lazy val（惰性 val）声明，意思是当需要计算时才使用，避免重复计算。

---

### ⚪ 了解 8：scala 的数据类型有哪些，你用过哪些？（原文第 3 节）

**【核心结论】**
Scala 的类型和 Java 中的大多一样（包括类型描述和数值区间），所有类型都继承自 Any，分为数值类型 AnyVal 与引用类型 AnyRef 两大类，Scala 中一切数据都是对象、都是 Any 的子类。数据类型遵守低精度值类型向高精度值类型自动转换（隐式转换），StringOps 是对 Java 中 String 的增强。实际开发中用得最多的是 String、Int 等。

```text
                                     Any
                                      │
               ┌──────────────────────┴──────────────────────┐
            AnyVal                                         AnyRef
               │                                              │
   ┌───┬───┬───┼───┬───┬───┬────┬──────┐        ┌─────────────┼─────────────┐
   │   │   │   │   │   │   │    │      │   (Scala collections)      (Other Scala classes)
 Byte Short Int Long Float Double Char Boolean Unit      │             │
   │   │   │   │   │   │   │                            ▼             ▼
   ▼   ▼   ▼   ▼   ▼   ▼   ▼                       (all java classes)
   └───┴───┴───┴───┴───┴───┘                              │
               ▲                                          ▼
       StringOps / String                                Null
               │                                          │
               └────────────────────┬─────────────────────┘
                                    ▼
                                 Nothing

  图例：  ──►  Subtype（子类型关系）
          ──►  Implicit Conversion（隐式转换，低精度值类型 → 高精度值类型）
                                          Class Hierarchy
```

---

### ⚪ 了解 9：Scala 类型系统中 Nil、Null、None、Nothing 四个类型的区别？（原文第 4 节）

**【核心结论】**
Null 是一个 trait（特质），是所有引用类型 AnyRef 的子类型，null 是 Null 唯一的实例；Nothing 也是一个 trait，是所有类型 Any（包括值类型和引用类型）的子类型，它不再有子类型、也没有实例，通常为一个方法抛出异常时设置默认返回类型。Nil 代表一个 List 空类型，等同 List[Nothing]；None 是 Option 的一个实例，代表空结果集的返回。

---

### ⚪ 了解 10：Scala 中的方法（Method）和函数（Function）有什么区别？（原文第 5 节）

**【核心结论】**
方法通过 def 定义，是类、特质或对象的一部分，必须依附于类或对象、不能独立存在，通过对象或类实例调用；函数通过 val 或 var 定义（通常使用匿名函数或函数字面量），可以独立存在并直接调用。函数可以作为参数传递或从其他函数返回，方法不能直接这样做，但可以通过方法转换为函数。

---

### ⚪ 了解 11：在 scala 里，什么是高阶函数？（原文第 6 节）

**【核心结论】**
Scala 中函数是一等公民，函数本身就像 Int 一样也是一种数据类型（Int 类型的祖先类是 AnyValue，函数类型的祖先类是 AnyRef），每个函数背后都有对应的 Function 类型（Function0、Function1 … Function22）。常见高阶用法有：函数作为值传递、函数作为参数传递、局部函数和偏应用函数、作为函数返回值返回、柯里化、闭包。

```text
  ┌──────────────┐
  │  Function    │          ← 所有函数的背后都有一个对应的 Function 类型
  ├──────────────┤
  │  Function0   │          （Function0、Function1、Function2 ... Function22）
  ├──────────────┤
  │  Function1   │
  ├──────────────┤
  │  Function2   │
  ├──────────────┤
  │  Function3   │
  ├──────────────┤
  │  Function4   │
  ├──────────────┤
  │  Function5   │
  ├──────────────┤
  │  Function6   │
  ├──────────────┤
  │     ...      │
  └──────────────┘
```

---

### ⚪ 了解 12：如何理解 Scala 中的单例对象（object）的作用？（原文第 9 节）

**【核心结论】**
Scala 中没有 static，用 object 关键字实现单例模式：object 声明不能带参数，其余完全和类声明一致，其中声明的成员默认都是 static。object 编译会生成两个 class 文件（一个带 $、一个不带 $），不带 $ 的是含 main 方法的入口类且被 final 修饰，因此 object 不可以继承，其构造方法也是私有的，所以是单例。当 class 与 object 同名时为伴生关系（伴生类 / 伴生对象），伴生对象中的 private 属性和方法可以通过伴生对象名（类名）直接调用访问。

---

### ⚪ 了解 13：在 scala 中，case class 和 class 的区别有哪些？（原文第 11 节）

**【核心结论】**
case class 是为不可变数据建模而设计的：属性默认是 val 且不可变，编译器自动生成 equals、hashCode、toString、copy、apply、unapply 并自动生成伴生对象，构造器参数默认是 public val，创建实例可省略 new，天然支持模式匹配。class 更通用、默认可变（属性是 var），上述方法不会自动生成、没有伴生对象、必须用 new 创建，构造器参数默认是 private（需显式声明 val 或 var）。用途上 case class 适合领域模型、DTO、配置对象等不可变数据模型，class 适合需要自定义行为或可变状态的场景。

---

### ⚪ 了解 14：什么是 scala 中的模式匹配？作用及原理分别是什么？（原文第 14 节）

**【核心结论】**
模式匹配用于检查和匹配数据的结构或内容，类似 Java 的 switch 但功能更强大、更灵活，不仅能匹配值，还能匹配类型、数据结构（如列表、元组、case class 等），甚至可结合条件做复杂匹配。语法上用 match 关键字后跟一系列 case 分支，`_` 是通配符、表示默认分支（类似 switch 中的 default）。实现原理是提取器（Extractor）——一个带有 unapply 或 unapplySeq 方法的对象，unapply 用于提取固定数量的值（如 case class 或元组），unapplySeq 用于提取可变数量的值（如列表）。

---

### ⚪ 了解 15：Scala 泛型里的协变，逆变，非变？（原文第 15 节）

**【核心结论】**
变型（variance）是指如何根据组成类型之间的子类型关系来确定更复杂的类型之间的子类型关系：若 A 是 B 的子类型且组合出的 C[A] 依旧是 C[B] 的子类，则为协变（covariant），用 [+A] 表示，常见如 List[+A]；若 C[A] 反转成 C[B] 的父类，则为逆变（contravariant），用 [-A] 表示。默认类型是不变的，写成 [A]，即不用写加减号。

---

### ⚪ 了解 16：手写 Scala 实现从一个文本里面读取，统计出现次数 top3 的单词？（原文第 16 节）

**【核心结论】**
思路四步：读取文本文件、用 `\\W+` 按非单词字符拆分为单词、用 `HashMap[String, Int]().withDefaultValue(0)` 转小写累加计数、`toSeq.sortBy(-_._2).take(3)` 按次数降序取前 3 个。

```scala
import scala.io.Source
import scala.collection.mutable.HashMap

object WordCountTop3 {
  def main(args: Array[String]): Unit = {
    // 1. 读取文本文件
    val filename = "input.txt" // 替换为你的文件路径
    val lines = Source.fromFile(filename).getLines().mkString(" ")

    // 2. 将文本内容拆分为单词
    val words = lines.split("\\W+") // 使用正则表达式按非单词字符拆分

    // 3. 统计每个单词的出现次数
    val wordCounts = HashMap[String, Int]().withDefaultValue(0)
    for (word <- words) {
      val lowerWord = word.toLowerCase() // 忽略大小写
      wordCounts(lowerWord) += 1
    }

    // 4. 按出现次数排序，取前 3 个单词
    val top3Words = wordCounts.toSeq
      .sortBy(-_._2) // 按出现次数降序排序
      .take(3)       // 取前 3 个

    // 5. 输出结果
    println("Top 3 words:")
    top3Words.foreach { case (word, count) =>
      println(s"$word: $count")
    }
  }
}
```

---

### ⚪ 了解 17：用 scala 手写一个二分查找？（原文第 17 节）

**【核心结论】**
对已排序数组用左右指针收敛区间：`mid = left + (right - left) / 2` 避免溢出，`arr(mid)` 与 target 比较后收缩 left / right，命中返回 mid，循环结束仍未找到返回 -1。

```scala
object BinarySearch {
  /**
   * 二分查找函数
   *
   * @param arr    已排序的数组
   * @param target 要查找的目标值
   * @return 如果找到目标值，返回其索引；否则返回 -1
   */
  def binarySearch(arr: Array[Int], target: Int): Int = {
    var left = 0
    var right = arr.length - 1

    while (left <= right) {
      val mid = left + (right - left) / 2 // 避免溢出
      if (arr(mid) == target) {
        return mid // 找到目标值，返回索引
      } else if (arr(mid) < target) {
        left = mid + 1 // 目标值在右半部分
      } else {
        right = mid - 1 // 目标值在左半部分
      }
    }
    -1 // 未找到目标值
  }

  def main(args: Array[String]): Unit = {
    val arr = Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10) // 已排序的数组
    val target = 7 // 要查找的目标值

    val result = binarySearch(arr, target)

    if (result != -1) {
      println(s"目标值 $target 在数组中的索引为：$result")
    } else {
      println(s"目标值 $target 未找到")
    }
  }
}
```

---

### ⚪ 了解 18：Scala 的尾递归？（原文第 18 节）

**【核心结论】**
尾递归是一种优化技术：递归函数的最后一个操作是递归调用自身、并且没有其他操作需要执行，因此每次递归调用都在当前函数末尾进行、不会产生新的栈帧，可避免栈溢出，空间复杂度变为常数级别。用 `@annotation.tailrec` 注解让编译器检查该函数是否符合尾部递归的要求。

```scala
def factorial(n: Int): Int = {
  @annotation.tailrec
  def loop(n: Int, acc: Int): Int = {
    if (n <= 0) acc
    else loop(n - 1, acc * n)
  }

  loop(n, 1)
}
```

---

## ✅ 自测清单

> 进度：0/18（✅ 0 / 🟨 0 / ⬜ 18）｜ 最近复习：— ｜ 待攻克：0

下表按熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | scala 中的柯里化指的是什么？使用场景是什么？ | 熟悉 | ⬜ | — | 未复习 |
| 2 | scala 中的闭包指的是什么？闭包是函数吗？使用场景有哪些？ | 熟悉 | ⬜ | — | 未复习 |
| 3 | scala 中的 case class 和 case object 的作用是什么？ | 熟悉 | ⬜ | — | 未复习 |
| 4 | trait（特质）和 abstract class（抽象类）的区别？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | Scala 中的隐式转换指的是什么？ | 熟悉 | ⬜ | — | 未复习 |
| 6 | Scala 和 Java 的本质区别是什么？两者有什么联系？ | 了解 | ⬜ | — | 未复习 |
| 7 | var、val 和 def 三个关键字之间的区别？ | 了解 | ⬜ | — | 未复习 |
| 8 | scala 的数据类型有哪些，你用过哪些？ | 了解 | ⬜ | — | 未复习 |
| 9 | Nil、Null、None、Nothing 四个类型的区别？ | 了解 | ⬜ | — | 未复习 |
| 10 | 方法（Method）和函数（Function）有什么区别？ | 了解 | ⬜ | — | 未复习 |
| 11 | 在 scala 里，什么是高阶函数？ | 了解 | ⬜ | — | 未复习 |
| 12 | 如何理解 Scala 中的单例对象（object）的作用？ | 了解 | ⬜ | — | 未复习 |
| 13 | 在 scala 中，case class 和 class 的区别有哪些？ | 了解 | ⬜ | — | 未复习 |
| 14 | 什么是 scala 中的模式匹配？作用及原理分别是什么？ | 了解 | ⬜ | — | 未复习 |
| 15 | Scala 泛型里的协变、逆变、非变？ | 了解 | ⬜ | — | 未复习 |
| 16 | 手写 Scala 统计文本中出现次数 top3 的单词？ | 了解 | ⬜ | — | 未复习 |
| 17 | 用 scala 手写一个二分查找？ | 了解 | ⬜ | — | 未复习 |
| 18 | Scala 的尾递归是什么？怎么写？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与熟悉 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · 被问到的 Java / Scala 对比题

面试里问到的对比题是 ____（如 Scala 和 Java 的本质区别 / 方法与函数 / case class 与 class），我当时的开场是 ____，被追问到 ____ 时答得不完整，回来补的是 ____ 这一条。我确认对方想要的答案是"____"层面，而不是语法细节层面。

#### 2026-12-13 · case class 与 implicit 我实际用过的位置

我项目里用 case class 建模的场景是 ____，构造器参数有没有显式声明 var：____；用到 implicit 的地方是 ____（隐式参数 / 隐式类 / 类型类 Show），当时是为了 ____，遇到过的坑是 ____。

#### 2026-12-13 · 三道手写题的练习记录

三道手写题里我独立写出来的是 ____，卡住的是 ____（top3 单词的 ____ 步骤 / 二分查找的 ____ 边界 / 尾递归的 ____ 累加器），二次默写的日期是 ____，没写对的原因是 ____。

**面试回顾**

被问到 Scala 那题时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Scala 的 ____ 和 Java 的 ____ 放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：09-00 Spark面试说明与知识框架
- **上游基础**：09-03 Spark Core核心原理-RDD血缘容错与OOM
- **下游深入**：09-04 Spark RDD算子系列-常用算子与Shuffle判断
- **被追问延伸**：09-11 Spark综合面试-流批选型与Join规划
- **被追问延伸**：09-88 Spark核心必背-80%面试速通
