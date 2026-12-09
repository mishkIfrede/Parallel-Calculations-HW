public class PersonSingleton {
    int id = genId();
    volatile static PersonSingleton instance;
    PersonSingleton getInstance() {
        if (instance == null) {
            synchronized(PersonSingleton.class) {
                if (instance == null) {
                    instance = new PersonSingleton();
                }
            }
        }
        return instance;
    }
    public int genId() {
        return 11;
    }
}
